"""COBOL fixed-width record helpers for PySpark DataFrames.

CobolField and CobolGroup describe a copybook layout (column name, byte length, text-vs-number,
sign, scale). The cobol_* functions use that metadata to do what a COBOL MOVE, group READ, OPEN
or WRITE needs: pad or zero-fill a value to its field's shape, split a group's raw bytes into its
items, rebuild a group's bytes from its items after one of them changes, and write records to
one table per COBOL file.

Example:
    cobol_move(df, K70_CARD_KIND, "70", within=(K70_RECORD_GROUP,))

    This moves "70" into the 2-byte K70_CARD_KIND field and, because of within=, rebuilds
    K70_RECORD_GROUP's whole-record bytes afterward so it still reflects every item's current
    value.

Attributes:
    NAMES (tuple): Names of the cobol_* functions this module exposes.
    SPACES (CobolFigurative): Figurative constant filled with " ".
    ZEROS (CobolFigurative): Figurative constant filled with "0".
    LOW_VALUES (CobolFigurative): Figurative constant filled with "\\x00".
    HIGH_VALUES (CobolFigurative): Figurative constant filled with "\\xff".
    COBOL_WRITES (dict): COBOL file name -> number of WRITEs in its current run.
    COBOL_OPEN (dict): COBOL file name -> True once cobol_open has opened it.
"""

import contextlib
import functools
import json
import logging
import os
import re
import sys
import time
import traceback
import uuid
from collections import Counter, deque
from contextvars import ContextVar
from dataclasses import dataclass, fields, replace
from decimal import Decimal
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.errors import PySparkException, PythonException, QueryContextType
from pyspark.sql import Column, DataFrame, Window

logger = logging.getLogger(__name__)

NAMES = (
    "cobol_text", "cobol_number", "cobol_padding", "cobol_record", "cobol_length",
    "cobol_value", "cobol_set", "cobol_digits", "cobol_split", "cobol_bytes", "cobol_move",
    "cobol_set_module", "cobol_table", "cobol_open", "cobol_write",
)


@dataclass(frozen=True)
class CobolField:
    """One COBOL field: its column, its length, and how a MOVE fills it.

    Attributes:
        column (str): Name of the DataFrame column that holds the field.
        length (int): Field length in bytes (characters).
        kind (str): "number" for a numeric field (zero-filled on the left); any other value,
            default "text", is treated as text (cut and space-filled on the right).
        signed (bool): Whether a numeric field carries a sign as a trailing overpunch character.
        scale (int): Number of implied decimal places of a numeric field.
    """
    column: str
    length: int
    kind: str = "text"        # "text": cut + space-fill right · "number": zero-fill left
    signed: bool = False
    scale: int = 0
    picture: str = ""         # numeric-edited PICTURE, such as "ZZ,ZZ9", with kind "text"
    usage: str = "display"    # "display", "comp" or "comp-3" (kind "number"); length stays the digit count


def cobol_text(col, field):
    """Formats a value as the field's text.

    The value is cast to string, then cut or space-filled on the right to the field's length.
    A null value becomes all spaces.

    Args:
        col (Column): The value to format.
        field (CobolField): The target field; only its length is used.

    Returns:
        Column: A string of exactly field.length characters.
    """
    return F.rpad(F.coalesce(col.cast("string"), F.lit("")), field.length, " ")


# COBOL zoned-decimal overpunch: a signed DISPLAY field keeps its sign in the last digit's
# character instead of a separate byte (SIGN IS TRAILING, no SEPARATE — the PIC S9(n) default).
_OVERPUNCH_NEGATIVE = {"0": "}", "1": "J", "2": "K", "3": "L", "4": "M",
                       "5": "N", "6": "O", "7": "P", "8": "Q", "9": "R"}
_OVERPUNCH_POSITIVE = {v: k for k, v in _OVERPUNCH_NEGATIVE.items()}
_OVERPUNCH_PLUS = {"0": "{", "1": "A", "2": "B", "3": "C", "4": "D",
                   "5": "E", "6": "F", "7": "G", "8": "H", "9": "I"}
_OVERPUNCH_DIGITS = {**_OVERPUNCH_POSITIVE, **{v: k for k, v in _OVERPUNCH_PLUS.items()}}


def _translate_last_char(text, length, table):
    """Replaces the character at position length using a translation table.

    Args:
        text (Column): The string to translate.
        length (int): The 1-based position of the character to replace; characters before it
            are kept and any after it are dropped.
        table (dict): Maps an old character to its replacement. A character not in the table
            is kept as it is.

    Returns:
        Column: The first length - 1 characters of text followed by the translated character.
    """
    last = F.substring(text, length, 1)
    replaced = F.translate(last, "".join(table), "".join(table.values()))
    return F.concat(F.substring(text, 1, length - 1), replaced)


# Binary bytes are kept as text in code page 037, so a space is X'40'. X'FF' stays HIGH-VALUE.
_CP037 = bytes(range(255)).decode("cp037").replace("\xff", "\x9f") + "\xff"
_LATIN1 = bytes(range(256)).decode("latin-1")


def _storage_length(field):
    """Returns the bytes a field takes up: COMP is 2, 4 or 8, and COMP-3 holds two digits per byte."""
    if field.usage == "comp":
        return 2 if field.length <= 4 else 4 if field.length <= 9 else 8
    return field.length // 2 + 1 if field.usage == "comp-3" else field.length


def _binary_write(col, field):
    """Turns a number into the bytes of a COMP or COMP-3 field."""
    size = _storage_length(field)
    whole = F.floor(F.abs(col.cast(f"decimal(38,{field.scale})")) * 10 ** field.scale).cast("long")
    if field.usage == "comp":
        code = F.substring(F.lpad(F.hex(F.when(col < 0, -whole).otherwise(whole)), 16, "0"), 17 - 2 * size, 2 * size)
    else:
        sign = F.when(col < 0, "D").otherwise("C") if field.signed else F.lit("F")
        code = F.concat(F.lpad((whole % 10 ** field.length).cast("string"), 2 * size - 1, "0"), sign)
    text = F.translate(F.decode(F.unhex(code), "ISO-8859-1"), _LATIN1[1:], _CP037[1:])
    return F.coalesce(text, F.lit(" " * size))


def _binary_read(text, field):
    """Reads a number back from the bytes of a COMP or COMP-3 field. Bytes that are not a number give 0."""
    code = F.hex(F.encode(F.translate(text, _CP037[1:], _LATIN1[1:]), "ISO-8859-1"))
    if field.usage == "comp":
        bits = 8 * _storage_length(field)
        number = F.conv(code, 16, 10).cast("decimal(20,0)")
        if field.signed:
            number = F.when(number >= F.lit(Decimal(2 ** (bits - 1))), number - F.lit(Decimal(2 ** bits))).otherwise(number)
    else:
        digits = F.substring(code, 1, 2 * _storage_length(field) - 1)
        number = F.when(code.rlike("^[0-9]+[A-F]$"), digits.try_cast("decimal(20,0)"))
        number = F.when(code.rlike("[BD]$"), -number).otherwise(number)
    if field.scale:
        shape = f"decimal({field.length},{field.scale})"
        return F.coalesce((number / 10 ** field.scale).cast(shape), F.lit(0).cast(shape))
    return F.coalesce(number.cast("long"), F.lit(0))


def cobol_number(col, field):
    """Turns a number into a fixed-width string of digits.

    For example, 12.5 in a 5-digit field with 1 decimal place becomes "00125". If the field is
    signed, a negative number is marked by changing its last character. Null becomes spaces.

    Args:
        col (Column): The numeric value to format.
        field (CobolField): The target field; its length, signed and scale are used.

    Returns:
        Column: A string of exactly field.length characters.
    """
    if field.usage != "display":
        return _binary_write(col, field)
    value = col * 10 ** field.scale if field.scale else col
    digits = F.lpad((F.abs(value).cast("long") % 10 ** field.length).cast("string"), field.length, "0")
    if field.signed:
        negative = _translate_last_char(digits, field.length, _OVERPUNCH_NEGATIVE)
        positive = _translate_last_char(digits, field.length, _OVERPUNCH_PLUS)
        digits = F.when(value < 0, negative).otherwise(positive)
    return F.coalesce(digits, F.lit(" " * field.length))


def cobol_padding(df, fields):
    """Gives each field's column its COBOL shape, the way a MOVE does.

    Each column is replaced by cobol_number of itself for a "number" field, or by cobol_text
    otherwise.

    Args:
        df (DataFrame): The DataFrame holding the field columns.
        fields (Iterable[CobolField]): The fields to reshape.

    Returns:
        DataFrame: df with each field's column replaced by its formatted string.
    """
    for field in fields:
        shape = cobol_number if field.kind == "number" else cobol_text
        df = df.withColumn(field.column, shape(F.col(field.column), field))
    return df


def cobol_record(fields):
    """Builds a fixed-width record from the field columns.

    Args:
        fields (Iterable[CobolField]): The record's fields, in layout order.

    Returns:
        Column: Each field formatted with cobol_number ("number" fields) or cobol_text (other
        fields), concatenated in the given order.
    """
    shaped = [(cobol_number if f.kind == "number" else cobol_text)(F.col(f.column), f) for f in fields]
    return F.concat(*shaped)


@dataclass(frozen=True)
class CobolGroup:
    """A COBOL group: its column (the group's bytes as text) and its items in order.

    Attributes:
        column (str): Name of the DataFrame column that holds the group's bytes as text.
        items (tuple): The group's CobolField and CobolGroup items in COBOL order, FILLERs
            included. They lie end to end, and their lengths add up to the group's length.
        views (tuple): REDEFINES inside the group, as (offset, CobolField or CobolGroup)
            pairs, where offset is counted from the group's start. Only cobol_split reads them;
            they don't count toward the group's length or bytes.
    """
    column: str
    items: tuple              # CobolField or CobolGroup, COBOL order, FILLERs included
    views: tuple = ()         # REDEFINES inside: (offset, CobolField or CobolGroup), only read


@dataclass(frozen=True)
class CobolFigurative:
    """A figurative constant: its character fills a text or a group; a number gets 0.

    Attributes:
        char (str): The character repeated to fill a text field or group.
    """
    char: str


SPACES = CobolFigurative(" ")
ZEROS = CobolFigurative("0")
LOW_VALUES = CobolFigurative("\x00")
HIGH_VALUES = CobolFigurative("\xff")


def cobol_length(shape):
    """Returns the length of a field or group.

    Args:
        shape (CobolField | CobolGroup): The field or group to measure.

    Returns:
        int: A field's length, or for a group the sum of its items' lengths, computed
        recursively (FILLERs included, views excluded).
    """
    if isinstance(shape, CobolGroup):
        return sum(cobol_length(item) for item in shape.items)
    return _storage_length(shape)


def _fit_number(value, field):
    """Cuts a value to a number field's digits, decimals and sign, as a MOVE does."""
    text = value.cast("string")             # text may end in a sign character, such as 123456G
    digits = _translate_last_char(text, F.length(text), _OVERPUNCH_DIGITS)
    number = F.coalesce(value.try_cast("decimal(38,18)"), digits.try_cast("decimal(38,18)"))
    size = F.abs(number) % F.lit(Decimal(10) ** (field.length - field.scale))       # drop digits on the left
    size = F.floor(size, F.lit(field.scale)) if field.scale else F.floor(size)      # drop extra decimals
    shape = "int" if field.length <= 4 else "long"      # Spark needs an int for table subscripts
    if field.scale or field.length > 18:
        shape = f"decimal({field.length},{field.scale})"
    size = size.cast(shape)
    if field.signed:
        size = F.when(number < 0, -size).otherwise(size)
    return F.when(value.isNotNull(), F.coalesce(size, F.lit(0))).cast(shape)        # bad text gives 0


def _edit_number(value, field):
    """Formats a number with a numeric-edited PICTURE made of Z, 9, comma, point and a floating minus."""
    picture = re.sub(r"(.)\((\d+)\)", lambda m: m[1] * int(m[2]), field.picture)
    floating = picture.startswith("--")
    if set(picture) - set("Z9,.-") or ("-" in picture and not floating) or len(picture) != field.length:
        raise ValueError(f"{field.column}: PICTURE {field.picture} is not supported for length {field.length}")
    whole, _, part = picture.partition(".")
    scale = sum(symbol in "Z9" for symbol in part)
    length = sum(symbol in "Z9-" for symbol in whole) - floating + scale
    number = _fit_number(value, CobolField(field.column, length, "number", "-" in picture, scale))
    digits = cobol_number(number, CobolField(field.column, length, "number", False, scale))

    used, always, chars, shown = 0, False, [], []
    for i, symbol in enumerate(picture):
        if symbol in "Z9" or (symbol == "-" and i > 0):
            used += 1
            chars.append(F.substring(digits, used, 1))
        else:
            chars.append(F.lit(symbol))
        always = always or symbol in "9."       # from a 9 or the point on, every digit is printed
        shown.append(F.lit(True) if always else F.substring(digits, 1, used).rlike("[1-9]"))
    sign = F.when(number < 0, "-").otherwise(" ") if floating else F.lit(" ")
    out = []
    for i, char in enumerate(chars):
        before_first = shown[i + 1] if i + 1 < len(chars) else F.lit(False)
        out.append(F.when(shown[i], char).when(before_first, sign).otherwise(" "))
    text = F.concat(*out)
    blank = F.lit(" " * field.length)
    return F.coalesce(text if "9" in picture else F.when(number == 0, blank).otherwise(text), blank)


def cobol_value(target, value):
    """Works out the value a MOVE puts into a field or group.

    A number field gets the value as it is; text is padded with spaces or cut to fit, so "AB"
    in 4 characters becomes "AB  ".

    Args:
        target (CobolField | CobolGroup): The receiving field or group.
        value (Column | CobolFigurative | Any): The value to move. A Python literal is wrapped
            with F.lit.

    Returns:
        Column: The value to store in target's column.
    """
    number = isinstance(target, CobolField) and target.kind == "number"
    if isinstance(value, CobolField):       # a sending field, so its PICTURE is known
        digits = not number and value.kind == "number"
        value = cobol_number(F.col(value.column), replace(value, signed=False, usage="display")) if digits else F.col(value.column)
    if logger.isEnabledFor(logging.DEBUG):
        source = ("figurative" if isinstance(value, CobolFigurative)
                  else "column" if isinstance(value, Column) else "literal")
        result = ("zero" if source == "figurative" else "as_is") if number else (
            "fill" if source == "figurative" else "pad_or_cut")
        logger.debug("cobol_value | target=%s | path=%s->%s:%s | length=%s", target.column, source,
                     "number" if number else "text", result, cobol_length(target))
    edited = isinstance(target, CobolField) and target.picture
    if edited and value is ZEROS:
        value = 0
    if edited and not isinstance(value, CobolFigurative):
        return _edit_number(value if isinstance(value, Column) else F.lit(value), target)
    if isinstance(value, CobolFigurative):
        return F.lit(0) if number else F.lit(value.char * cobol_length(target))
    if not isinstance(value, Column):
        value = F.lit(value)
    if number:
        return _fit_number(value, target)
    return F.rpad(F.coalesce(value.cast("string"), F.lit("")), cobol_length(target), " ")


def cobol_set(df, column, value, when=None):
    """Sets a column to a value, optionally only on some rows.

    Args:
        df (DataFrame): The DataFrame to update.
        column (str): Name of the column to set.
        value (Column): The new value.
        when (Column, optional): A condition. When given, rows where it is not true keep their
            old value of column. Defaults to None (every row is set).

    Returns:
        DataFrame: df with column set to value.
    """
    if when is not None:
        value = F.when(when, value).otherwise(F.col(column))
    trace = _active_trace.get()
    if trace is not None:                   # only notes the expression for the log
        trace.note_set(column, value)
    return df.withColumn(column, value)


def cobol_digits(text, field):
    """Reads a number item back from its display digits.

    For example, "00125" with 1 decimal place becomes 12.5. A signed field reads a negative
    sign from its last character.

    Args:
        text (Column): The field's display digits.
        field (CobolField): The field; its length, signed and scale are used.

    Returns:
        Column: The number, or 0 when the (translated) text is not all digits.
    """
    if field.usage != "display":
        return _binary_read(text, field)
    if field.signed:
        last = F.substring(text, field.length, 1)
        negative = last.isin(*_OVERPUNCH_NEGATIVE.values())
        text = _translate_last_char(text, field.length, _OVERPUNCH_DIGITS)
    else:
        negative = F.lit(False)
    if field.scale:
        shape = f"decimal({field.length},{field.scale})"
        number = (text.cast("decimal(38,0)") / 10 ** field.scale).cast(shape)
    else:
        number = text.cast("long")
    number = F.when(negative, -number).otherwise(number)
    return F.when(text.rlike("^[0-9]+$"), number).otherwise(F.lit(0))


def cobol_split(df, group, when=None, source=None, at=1):
    """Refreshes every item of group from the group's bytes.

    For example, "70ABC" split into a 2-character and a 3-character field gives "70" and "ABC".
    Number fields are read back as numbers, and nested groups are split too.

    Args:
        df (DataFrame): The DataFrame holding the group and item columns.
        group (CobolGroup): The group to split.
        when (Column, optional): A condition. When given, rows where it is not true keep their
            old item values. Defaults to None.
        source (str, optional): Name of the column to read the bytes from. Defaults to None
            (group.column).
        at (int): 1-based position of the group's first byte in source. Defaults to 1.

    Returns:
        DataFrame: df with every item column (and every view column) of group refreshed.
    """
    if logger.isEnabledFor(logging.DEBUG):
        logger.debug("cobol_split | group=%s | source=%s | at=%s | items=%s | views=%s | when=%s",
                     group.column, source or group.column, at, len(group.items), len(group.views),
                     when is not None)
    source, base = source or group.column, at
    for offset, view in tuple((None, item) for item in group.items) + group.views:
        start = base + offset if offset is not None else at
        text = F.substring(F.col(source), start, cobol_length(view))
        if isinstance(view, CobolField) and view.kind == "number":
            text = cobol_digits(text, view)
        df = cobol_set(df, view.column, text, when)
        if isinstance(view, CobolGroup):
            df = cobol_split(df, view, when, source, start)
        if offset is None:
            at += cobol_length(view)
    return df


def cobol_bytes(shape):
    """Builds a field's or group's bytes as text from the item columns.

    Used to rebuild a group after one of its items changes.

    Args:
        shape (CobolField | CobolGroup): The field or group to build.

    Returns:
        Column: For a field, its column formatted with cobol_number ("number" fields) or
        cobol_text (other fields); for a group, its items' bytes concatenated in order,
        recursively.
    """
    if isinstance(shape, CobolGroup):
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("cobol_bytes | group=%s | items=%s | length=%s",
                         shape.column, len(shape.items), cobol_length(shape))
        return F.concat(*[cobol_bytes(item) for item in shape.items])
    return (cobol_number if shape.kind == "number" else cobol_text)(F.col(shape.column), shape)


# File I/O: COBOL WRITE / OPEN, modeled as one table per COBOL file, named from the program's
# module name (cobol_set_module) and the COBOL file name.

COBOL_WRITES = {}   # file -> its WRITEs so far in this run
COBOL_OPEN = {}      # file -> is it open

_module_name = None


def cobol_set_module(name):
    """Sets the current COBOL program's name, which cobol_table uses to name each file's table.

    Args:
        name (str): The program (module) name.
    """
    global _module_name
    _module_name = name


def cobol_table(file):
    """Returns the table name of a COBOL file: <program>_<file>.

    Args:
        file (str): The COBOL file name.

    Returns:
        str: The program name set by cobol_set_module and file, joined with "_" (empty or unset
        parts are skipped), lowercased, with "-" replaced by "_".
    """
    name = "_".join(part for part in (_module_name, file) if part).lower().replace("-", "_")
    return name


def cobol_open(df, file, mode="OUTPUT", when=None):
    """Runs a COBOL OPEN on file and returns its FILE STATUS.

    Marks the file as open; in "OUTPUT" mode it also empties the file's table so writing starts
    fresh. Does nothing if no row matches when.

    Args:
        df (DataFrame): The rows the OPEN runs for; its Spark session writes the table.
        file (str): The COBOL file name.
        mode (str): The OPEN mode. Only "OUTPUT" empties the table. Defaults to "OUTPUT".
        when (Column, optional): A condition that selects the rows the OPEN runs for.
            Defaults to None (every row).

    Returns:
        str: "41" if the file is already open, otherwise "00".
    """
    rows = df if when is None else df.filter(when)
    if rows.limit(1).count() == 0:
        return "00"
    if COBOL_OPEN.get(file):
        return "41"
    COBOL_OPEN[file] = True
    if mode != "OUTPUT":
        return "00"
    layout = ("cobol_row_no long, write_no long, sub_no long, advancing string, advance_by string, "
              "record string, key string")
    df.sparkSession.createDataFrame([], layout).write.mode("overwrite").saveAsTable(cobol_table(file))
    COBOL_WRITES[file] = 0
    return "00"


def cobol_write(df, file, record, after=None, before=None, when=None, extend=False, key=None):
    """Runs one COBOL WRITE: each row's record goes to the file's table (<program>_<file>).

    Rows with a key already used earlier in the same call are not written; they get
    invalid_key True so the caller can handle them, like COBOL's INVALID KEY.

    Example:
        df = cobol_write(df, "MASTER-FILE", record, key=F.col("master_key"))
        df = cobol_move(df, MASTER_STATUS, "24", when=F.col("invalid_key"))

    Args:
        df (DataFrame): The rows to write.
        file (str): The COBOL file name.
        record (Column): The record to write, cast to string.
        after (int | str | Column, optional): WRITE AFTER ADVANCING amount (a number of lines,
            a Column or "PAGE"). Defaults to None.
        before (int | str | Column, optional): WRITE BEFORE ADVANCING amount, used only when
            after is None. Defaults to None (with after None, a plain WRITE).
        when (Column, optional): A condition that selects the rows to write. Defaults to None
            (every row).
        extend (bool): Append even on the first WRITE of a run. Defaults to False.
        key (Column, optional): The record key, cast to string, for duplicate-key checking.
            Defaults to None (no check; every selected row is written).

    Returns:
        DataFrame: df with invalid_key set (True for a duplicate key, False otherwise,
        including rows not selected by when), replacing any existing invalid_key column.
    """
    write_no = COBOL_WRITES.get(file, 0) + 1
    row_no = F.col("cobol_row_no") if "cobol_row_no" in df.columns else F.lit(0)
    sub_no = F.col("ws_sub") if "ws_sub" in df.columns else F.lit(0)
    position = "AFTER" if after is not None else "BEFORE" if before is not None else None
    table = cobol_table(file)

    df = df.withColumn("__cobol_write_id__", F.monotonically_increasing_id()).cache()
    rows = df if when is None else df.filter(when)

    if key is not None:
        rows = rows.withColumn("__key__", key.cast("string"))
        rank = F.row_number().over(Window.partitionBy("__key__").orderBy(row_no, sub_no, "__cobol_write_id__"))
        rows = rows.withColumn("__rank__", rank)
        rows = rows.withColumn("invalid_key", F.col("__rank__") > 1)
    else:
        rows = rows.withColumn("__key__", F.lit(None).cast("string"))
        rows = rows.withColumn("invalid_key", F.lit(False))

    to_write = rows.filter(~F.col("invalid_key"))
    lines = to_write.select(
        row_no.cast("long").alias("cobol_row_no"),
        F.lit(write_no).cast("long").alias("write_no"),
        sub_no.cast("long").alias("sub_no"),
        F.lit(position).cast("string").alias("advancing"),
        F.lit(after if after is not None else before).cast("string").alias("advance_by"),
        record.cast("string").alias("record"),
        F.col("__key__").alias("key"),
    )
    lines.write.mode("append" if extend or write_no > 1 else "overwrite").saveAsTable(table)
    COBOL_WRITES[file] = write_no

    flags = rows.select("__cobol_write_id__", "invalid_key")
    result = df.drop("invalid_key") if "invalid_key" in df.columns else df
    result = result.join(flags, "__cobol_write_id__", "left").fillna({"invalid_key": False})
    return result.drop("__cobol_write_id__")


# Execution trace of cobol_move. It only writes to its own log and never changes a result.
#
# Set it once, in one of two ways. The calls to cobol_move stay as they are.
#   Environment: COBOL_TRACE_MODE=BASIC (also COBOL_TRACE_SAMPLE_ROWS, COBOL_TRACE_SHOW_VALUES, COBOL_TRACE_FILE)
#   Python:      cobol_trace_config(mode="DETAILED", sample_rows=5)
#
# Spark is lazy: a stage that is BUILT has only been planned. Only DETAILED runs it, on a few rows.

TRACE_MODES = ("OFF", "BASIC", "DETAILED")
_MAX_SAMPLE_ROWS = 100
_MAX_TEXT = 8000                # longer texts are cut in the log, and the log says so
_HANDLER_NAME = "cobol_move_trace_file"
_FIGURATIVE_NAMES = {" ": "SPACES", "0": "ZEROS", "\x00": "LOW_VALUES", "\xff": "HIGH_VALUES"}

_trace_log = logging.getLogger("cobol_move_trace")
_trace_log.propagate = False
_active_trace = ContextVar("cobol_move_active_trace", default=None)
_recent_moves = deque(maxlen=10)        # named in the log when a later Spark action fails
_trace_settings = {
    "mode": "OFF",
    "sample_rows": 5,
    "show_values": False,
    "log_file": str(Path(__file__).with_name("cobol_move_execution_trace.log")),
    "max_bytes": 10_000_000,
    "backup_count": 5,
}


def cobol_trace_config(mode=None, sample_rows=None, show_values=None, log_file=None, max_bytes=None,
                       backup_count=None):
    """Sets the execution trace for every cobol_move call. A setting left out keeps its value.

    Args:
        mode (str, optional): "OFF" (no trace), "BASIC" (parameters, expressions, stages and
            errors, with no Spark action) or "DETAILED" (also runs every stage on a few rows).
        sample_rows (int, optional): Rows read per stage in DETAILED mode, 1 to 100.
        show_values (bool, optional): True writes real values to the log. False writes X for a
            letter and 9 for a digit, and keeps spaces, signs and lengths.
        log_file (str | Path, optional): The log file. Use one file per job.
        max_bytes (int, optional): Size at which the log file is rotated.
        backup_count (int, optional): Number of rotated files to keep.

    Returns:
        dict: The settings now in use.

    Raises:
        ValueError: If a setting is not valid. Nothing is changed then.
    """
    new = dict(mode=mode, sample_rows=sample_rows, show_values=show_values, log_file=log_file,
               max_bytes=max_bytes, backup_count=backup_count)
    new = {**_trace_settings, **{name: setting for name, setting in new.items() if setting is not None}}
    new["mode"], new["log_file"] = str(new["mode"]).upper(), str(new["log_file"])
    if new["mode"] not in TRACE_MODES:
        raise ValueError(f"mode must be one of {', '.join(TRACE_MODES)}")
    if type(new["sample_rows"]) is not int or not 1 <= new["sample_rows"] <= _MAX_SAMPLE_ROWS:
        raise ValueError(f"sample_rows must be a whole number from 1 to {_MAX_SAMPLE_ROWS}")
    if type(new["show_values"]) is not bool:
        raise ValueError("show_values must be True or False")
    if any(type(new[name]) is not int or new[name] < 1 for name in ("max_bytes", "backup_count")):
        raise ValueError("max_bytes and backup_count must be whole numbers of at least 1")
    _trace_settings.update(new)

    for old in [h for h in _trace_log.handlers if h.get_name() == _HANDLER_NAME]:     # never two handlers
        _trace_log.removeHandler(old)
        old.close()
    if new["mode"] != "OFF":
        try:
            handler = RotatingFileHandler(new["log_file"], maxBytes=new["max_bytes"],
                                          backupCount=new["backup_count"], encoding="utf-8")
        except OSError as error:                # a log problem must not stop the job
            handler = logging.StreamHandler()
            logger.warning("cobol_move trace: cannot open %s (%s), writing to stderr", new["log_file"], error)
        handler.set_name(_HANDLER_NAME)
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
        _trace_log.addHandler(handler)
        _trace_log.setLevel(logging.DEBUG)
    return dict(_trace_settings)


def _trace_config_from_environment():
    """Reads the COBOL_TRACE_* variables. A wrong one gives a warning and leaves the trace OFF."""
    read = {name: os.environ.get(f"COBOL_TRACE_{name}") for name in ("MODE", "SAMPLE_ROWS", "SHOW_VALUES", "FILE")}
    if not any(read.values()):
        return
    try:
        rows, show = read["SAMPLE_ROWS"], read["SHOW_VALUES"]
        if show and show.lower() not in ("true", "false", "1", "0"):
            raise ValueError("COBOL_TRACE_SHOW_VALUES must be true or false")
        cobol_trace_config(mode=read["MODE"] or None, sample_rows=int(rows) if rows else None,
                           show_values=show.lower() in ("true", "1") if show else None, log_file=read["FILE"] or None)
    except ValueError as error:
        logger.warning("cobol_move trace stays OFF: %s", error)


# What is written to the log: values, expressions and errors, with real data hidden unless show_values is True

def _cut(text):
    return text if len(text) <= _MAX_TEXT else f"{text[:_MAX_TEXT]}... ({len(text) - _MAX_TEXT} more characters)"


def _shown(value):
    """One value for the log. Spaces, leading zeros, signs and decimals are kept."""
    if value is None:
        return None
    show = _trace_settings["show_values"]
    if isinstance(value, bool) or (isinstance(value, int) and show):
        return value
    text = format(value, "f") if isinstance(value, Decimal) and value.is_finite() else str(value)
    if not show:
        text = "".join("9" if c.isdigit() else "X" if c.isalpha() and c != "\xff" else c for c in text)
    return _cut(text if isinstance(value, str) else f"{type(value).__name__}({text})")


def _hide_literals(text, quotes=True):
    """Hides the quoted texts and the numbers in an expression or a message. Decimal types are kept."""
    if quotes:
        text = re.sub(r"(?<!\w)'(?:\\.|.)*?'(?!\w)", lambda m: f"<text:{len(m[0]) - 2}>", text, flags=re.S)
    return re.sub(r"(?i)(decimal\(\d+, ?\d+\)|<text:\d+>)|(?<![\w.])\d+(?:\.\d+)?(?:E[+-]?\d+)?(?!\w)",
                  lambda m: m[1] or "<number>", text)


def _expression(column):
    """The Spark expression of a Column, as text."""
    text = str(column).removeprefix("Column<'").removesuffix("'>")
    if not _trace_settings["show_values"]:
        # In F.expr a text can be in double quotes, and a Python dict is shown in braces
        text = re.sub(r'"(?:\\.|[^"\\])*"|\{.*\}', "<hidden>", text, flags=re.S)
        text = _hide_literals(text)
    return _cut(text)


def _bytes(shape):
    """The length of a field or group. A wrong declaration must still be written to the log."""
    try:
        return cobol_length(shape)
    except Exception as error:
        return f"cannot be worked out: {type(error).__name__}"


def _described(thing):
    """Describes a parameter: a field or group with all its settings, a value, a Column or a DataFrame."""
    if isinstance(thing, CobolField):
        return {"type": "CobolField", **{f.name: getattr(thing, f.name) for f in fields(thing)},
                "bytes": _bytes(thing)}
    if isinstance(thing, CobolGroup):
        return {"type": "CobolGroup", "column": thing.column, "bytes": _bytes(thing),
                "items": [_described(item) for item in thing.items],
                "views": [{"offset": offset, **_described(view)} for offset, view in thing.views]}
    if isinstance(thing, CobolFigurative):
        return {"type": "FIGURATIVE", "name": _FIGURATIVE_NAMES.get(thing.char, "other"), "char": thing.char}
    if isinstance(thing, Column):
        return {"type": "COLUMN", "expression": _expression(thing)}
    if isinstance(thing, DataFrame):
        return f"DataFrame with {len(thing.columns)} columns"
    if thing is None:
        return None
    if isinstance(thing, (tuple, list)):
        return [_described(part) for part in thing]
    size = {"length": len(thing)} if isinstance(thing, str) else {}
    return {"type": "LITERAL", "python_type": type(thing).__name__, **size, "value": _shown(thing)}


def _inputs(function, args, earlier=None, earlier_stage=""):
    """The parameters of an internal function by name. What the log already has is only named here."""
    described = {}
    for name, arg in zip(function.__code__.co_varnames, args):
        if name == "column":
            described[name] = arg
        elif isinstance(arg, (CobolField, CobolGroup)):
            described[name] = f"{type(arg).__name__} {arg.column}"
        else:
            described[name] = f"the result of {earlier_stage}" if arg is earlier and arg is not None else _described(arg)
    return described


def _layout_columns(shape):
    """The columns of a field or group, with all items and views inside it."""
    inside = (*shape.items, *(view for _, view in shape.views)) if isinstance(shape, CobolGroup) else ()
    return [shape.column, *(name for part in inside for name in _layout_columns(part))]


# The parts of a Spark message that are names or types. Every other part can hold data.
_SAFE_MESSAGE_PARTS = {
    "objectName", "proposal", "columnName", "fieldName", "functionName", "routineName", "relationName", "inputType",
    "requiredType", "sourceType", "targetType", "srcType", "actualType", "expectedType", "dataType", "dataTypes", "type",
    "config", "ansiConfig", "arg_name", "arg_type", "expected_type", "attr_name",
}


def _error_text(error):
    """The message of an exception. Without show_values the data in it and the Spark plan are hidden."""
    text = str(error)
    if _trace_settings["show_values"]:
        return _cut(text)
    if isinstance(error, PythonException):
        return "An error in a Python function that Spark runs. Its text is hidden."
    text, state, _ = re.split(r"(SQLSTATE: \w{5}|$)", text.strip(), maxsplit=1)
    names_only = isinstance(error, (AttributeError, ImportError, NameError, TypeError))
    if isinstance(error, PySparkException):
        parts = [str(part) for name, part in (error.getMessageParameters() or {}).items() if name not in _SAFE_MESSAGE_PARTS]
        for part in sorted(parts, key=len, reverse=True):
            if len(part) > 1:
                text = text.replace(part, "<hidden>")
    return _cut(_hide_literals(text, quotes=not names_only) + state)


def _error_details(error):
    """Type and message of an exception, and for a Spark error its class and where its expression was written."""
    details = {"exception_type": type(error).__name__, "message": _error_text(error)}
    if isinstance(error, PySparkException):
        details.update(spark_error_class=error.getCondition(), sqlstate=error.getSqlState())
        try:
            origin = [f"{c.fragment()} at {_path(c.callSite())}" for c in error.getQueryContext()
                      if c.contextType() == QueryContextType.DataFrame]
        except Exception:                       # not every Spark error has this
            origin = []
        if origin:
            details["spark_expression_written_at"] = origin
    return details


def _traceback_text(error):
    """The complete traceback. Without show_values the source lines are left out, as they can hold data."""
    if _trace_settings["show_values"]:
        return "".join(traceback.format_exception(error)).rstrip()
    parts, seen = [], set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        lines = [f'  File "{f.filename}", line {f.lineno}, in {f.name}' for f in traceback.extract_tb(error.__traceback__)]
        message = f"{type(error).__name__}: {_error_text(error)}"
        parts.append("\n".join(["Traceback (most recent call last):", *lines, message]))
        error = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    return "\n\nThis error led to the next one:\n\n".join(reversed(parts))


def _prepare_traceback(record):
    if record.exc_info and record.exc_info[1]:
        record.exc_text = _traceback_text(record.exc_info[1])           # used by every handler
    return True


for _old in list(_trace_log.filters):           # the module may be loaded more than once
    _trace_log.removeFilter(_old)
_trace_log.addFilter(_prepare_traceback)


def _write_trace(level, execution, event, error=None, **details):
    """Writes one line: execution ID | event | name=value | name=value. The values are JSON."""
    parts = [f"{name}={_cut(json.dumps(detail, default=str))}" for name, detail in details.items()]
    _trace_log.log(level, "%s", " | ".join([execution, f"{event:<13}", *parts]), exc_info=error)


def _path(name):
    """A file path with forward slashes, which is easier to read and copy from the log."""
    return name.replace("\\", "/")


def _callers(limit):
    """The nearest callers outside this file, as (file path, line, function). Does not read source files."""
    frame, found = sys._getframe(1), []
    while frame is not None and len(found) < limit:
        code = frame.f_code
        if code.co_filename not in (_THIS_FILE, contextlib.__file__):
            found.append((_path(code.co_filename), frame.f_lineno, getattr(code, "co_qualname", code.co_name)))
        frame = frame.f_back
    return found or [("unknown", 0, "unknown")]


_THIS_FILE = cobol_set.__code__.co_filename


def _never_fails(method):
    """A problem inside the trace is written to the log and never reaches the caller."""
    @functools.wraps(method)
    def safe(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception as error:
            try:
                _write_trace(logging.WARNING, self.id, "TRACE_PROBLEM", error, part=method.__name__)
            except Exception:
                logger.warning("cobol_move trace: %s failed with %s", method.__name__, type(error).__name__)
    return safe


class _NoTrace:
    """Used when the mode is OFF: only runs the functions."""

    def __enter__(self):
        return self

    def __exit__(self, *error):
        return False

    def stage(self, name, function, *args):
        return function(*args)

    def skip(self, name, function, reason):
        pass

    def finish(self, df):
        return df


_NO_TRACE = _NoTrace()


class _MoveTrace:
    """Writes the trace of one cobol_move call."""

    def __init__(self, df, target, value, when, within):
        self.id = uuid.uuid4().hex[:12]
        self.started = time.perf_counter()
        self.detailed = _trace_settings["mode"] == "DETAILED"
        self.df, self.when = df, when           # the latest DataFrame and condition
        self.number, self.stages = 0, []        # one text per stage, for the summary
        self.completed, self.failed = None, None
        self.input_problem = None
        self.result, self.result_stage = None, ""       # the last Column that a stage returned
        self.sets = {}                          # columns set in the current stage -> their expression
        self.all_set = set()                    # columns set so far
        self.relevant, self.types = [], {}
        self.caller, self.target = "unknown", getattr(target, "column", repr(type(target).__name__))
        self._write_start(df, target, value, when, within)
        if self.detailed:
            self._check_inputs(df, value, when)

    def __enter__(self):
        self.token = _active_trace.set(self)
        return self

    def __exit__(self, kind, error, trace):
        _active_trace.reset(self.token)
        if error is not None and self.failed is None:
            self._write_failure("BETWEEN_STAGES", cobol_move, "BUILD", error, ())
        self._write_summary()
        return False                            # the original exception goes on to the caller

    # ---- the stages

    def stage(self, name, function, *args):
        """Runs one internal operation. In DETAILED mode its result is also evaluated on a few rows."""
        self.number += 1
        self.sets = {}
        started = time.perf_counter()
        try:
            result = function(*args)
        except Exception as error:
            self._write_failure(name, function, "BUILD", error, args)
            raise
        built = time.perf_counter()
        frame = isinstance(result, DataFrame)
        sample = None
        if self.detailed:
            # With a condition, the value counts only where it is true, just as in the MOVE
            columns = ({c: _column(c) for c in self.sets} if frame else
                       {"result": result if self.when is None else F.when(self.when, result)})
            try:
                sample = self._sample(result if frame else self.df, columns)
            except Exception as error:
                self._write_failure(name, function, "EVALUATION", error, args,
                                    self._failing_column(result if frame else self.df, columns))
                raise
        self.completed = f"{self.number} {name}"
        self.stages.append(f"{self.completed}: {'BUILT' if sample is None else 'EVALUATED'}")
        self._write_stage(name, function, args, result, sample, built - started, time.perf_counter() - built)
        if frame:
            self.df = result
        else:
            self.result, self.result_stage = result, self.completed
        if name == "SAVE_CONDITION":            # from here on the stages use the saved condition
            self.when = F.col(args[1])
        return result

    @_never_fails
    def skip(self, name, function, reason):
        self.number += 1
        self.stages.append(f"{self.number} {name}: SKIPPED")
        _write_trace(logging.DEBUG, self.id, "STAGE", number=self.number, stage=name, function=function,
                     status="SKIPPED", reason=reason)

    def finish(self, df):
        """Writes the final output. In DETAILED mode it is also evaluated on a few rows."""
        sample = None
        if self.detailed:
            columns = {name: _column(name) for name in df.columns if name in self.all_set}
            try:
                sample = self._sample(df, columns)
            except Exception as error:
                self._write_failure("FINAL_OUTPUT", cobol_move, "EVALUATION", error, (),
                                    self._failing_column(df, columns))
                raise
        self._write_output(df, sample)
        return df

    def note_set(self, column, value):
        """Called by cobol_set, also from inside cobol_split."""
        self.sets[column] = value
        self.all_set.add(column)

    # ---- bounded Spark actions, used only in DETAILED mode

    def _sample(self, df, columns):
        if not columns:
            return []
        rows = df.select([column.alias(name) for name, column in columns.items()]).limit(_trace_settings["sample_rows"])
        return [dict(zip(columns, row)) for row in rows.collect()]

    def _failing_column(self, df, columns):
        """Finds which column of a failed sample has the problem, by trying them one at a time."""
        for name, column in list(columns.items())[:50]:
            try:
                self._sample(df, {name: column})
            except Exception:
                return name
        return None

    @_never_fails
    def _check_inputs(self, df, value, when):
        """Reads a sample of the input. A problem here is only noted: the stage that uses the input reports it."""
        once = Counter(df.columns)              # after a join, two columns can have the same name
        columns = {name: _column(name) for name in self.relevant if once[name] == 1}
        sent = _column(value.column) if isinstance(value, CobolField) else value
        if isinstance(when, Column):
            columns["(when)"] = when
        if isinstance(sent, Column):
            columns["(value)"] = F.when(when, sent) if isinstance(when, Column) else sent
        try:
            rows = self._sample(df, columns)
        except Exception as error:
            self.input_problem = self._failing_column(df, columns)
            _write_trace(logging.WARNING, self.id, "INPUT_PROBLEM", part=self.input_problem, **_error_details(error))
        else:
            self._write_rows("INPUT_ROW", rows)

    # ---- writing

    @_never_fails
    def _write_input(self, parameter, value, **details):
        _write_trace(logging.DEBUG, self.id, "INPUT", parameter=parameter, **details, value=_described(value))

    @_never_fails
    def _write_start(self, df, target, value, when, within):
        path, line, function = _callers(1)[0]
        self.caller = f"{path}:{line}"
        _write_trace(logging.INFO, self.id, "START", mode=_trace_settings["mode"], script=Path(path).name, path=path,
                     line=line, function=function, target=self.target)
        groups = within if isinstance(within, (tuple, list)) else ()
        shapes = [shape for shape in (target, *groups) if isinstance(shape, (CobolField, CobolGroup))]
        self.types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        read = set()
        for part in (value, when):
            if isinstance(part, Column):
                read |= set(re.findall(r"\w+", str(part)))
            elif isinstance(part, CobolField):
                read.add(part.column)
        layout = [name for shape in shapes for name in _layout_columns(shape)]
        real_name = {name.lower(): name for name in self.types}          # Spark ignores upper and lower case
        self.relevant = list(dict.fromkeys(real_name.get(name.lower(), name) for name in (
            *(name for name in self.types if name in read), *layout)))
        _write_trace(logging.DEBUG, self.id, "INPUT", parameter="df", column_count=len(self.types),
                     relevant_types={name: self.types[name] for name in self.relevant if name in self.types},
                     not_in_df=[name for name in self.relevant if name not in self.types], schema=self.types)
        self._write_input("target", target)
        self._write_input("value", value)
        self._write_input("when", when)
        self._write_input("within", within, rebuild_order=[getattr(group, "column", "not a group") for group in groups])

    def _write_rows(self, event, rows, **details):
        for number, row in enumerate(rows, 1):
            _write_trace(logging.DEBUG, self.id, event, row=number, **details,
                         values={name: _shown(value) for name, value in row.items()})

    @_never_fails
    def _write_stage(self, name, function, args, result, sample, build_time, evaluation_time):
        details = {"input": _inputs(function, args, self.result, self.result_stage)}
        if isinstance(result, DataFrame):
            before, after = self.df.columns, result.columns
            types = dict(result.dtypes)
            details.update(expressions={c: _expression(value) for c, value in self.sets.items()},
                           columns_before=len(before), columns_after=len(after),
                           columns_added=[c for c in after if c not in before],
                           types_after={c: types.get(c) for c in self.sets})
        else:
            details["expression"] = _expression(result)
        details["evaluation"] = (f"OK on {len(sample)} rows, {evaluation_time * 1000:.0f} ms" if sample is not None
                                 else "NOT RUN (Spark is lazy)")
        _write_trace(logging.DEBUG, self.id, "STAGE", number=self.number, stage=name, function=function.__name__,
                     status="BUILT", build_ms=round(build_time * 1000, 1), **details)
        self._write_rows("STAGE_ROW", sample or (), stage=name)

    @_never_fails
    def _write_output(self, df, sample):
        types = dict(df.dtypes)
        _write_trace(logging.DEBUG, self.id, "OUTPUT", column_count=len(types), returned="DataFrame",
                     types={name: types[name] for name in self.relevant if name in types},
                     types_changed={name: [old, types[name]] for name, old in self.types.items()
                                    if types.get(name, old) != old},
                     columns_added=[name for name in types if name not in self.types],
                     evaluation=f"OK on {len(sample)} rows" if sample is not None else "NOT RUN (Spark is lazy)")
        self._write_rows("OUTPUT_ROW", sample or ())

    @_never_fails
    def _write_failure(self, name, function, phase, error, args, column=None):
        self.failed = f"{self.number} {name}" if args else name
        inside, line = [], None
        step = error.__traceback__
        while step is not None:                 # the way through this file, with the field at each step
            code, names = step.tb_frame.f_code, step.tb_frame.f_locals
            if code.co_filename == _THIS_FILE and not isinstance(names.get("self"), _MoveTrace):
                shapes = [f"{k}={v.column}" for k, v in names.items() if isinstance(v, (CobolField, CobolGroup))]
                inside.append(f"{code.co_name}:{step.tb_lineno}" + (f" ({', '.join(shapes)})" if shapes else ""))
                line = step.tb_lineno
            step = step.tb_next
        if line is None:                        # an evaluation: show the line of cobol_move that has the stage
            frame = sys._getframe(1)
            while frame is not None and frame.f_code is not cobol_move.__code__:
                frame = frame.f_back
            line = frame.f_lineno if frame else None
        if phase == "BUILD" and self.sets:
            column = list(self.sets)[-1]        # the column that cobol_set was working on
        self.stages.append(f"{self.failed}: FAILED")
        _write_trace(logging.ERROR, self.id, "FAILED", error, stage=self.failed, function=function.__name__, phase=phase,
                     file=_path(_THIS_FILE), line=line, inside=inside, column=column, last_completed=self.completed,
                     input_problem=self.input_problem, **_error_details(error), target=self.target,
                     input=_inputs(function, args, self.result, self.result_stage),
                     called_from=[f"{path}:{number} in {caller}" for path, number, caller in _callers(8)])

    @_never_fails
    def _write_summary(self):
        status = "FAILED" if self.failed else "EVALUATED" if self.detailed else "BUILT"
        _recent_moves.append(f"{self.id} {self.target} {status} {self.caller}")
        _write_trace(logging.ERROR if self.failed else logging.INFO, self.id, "SUMMARY", status=status,
                     target=self.target, called_from=self.caller, stages=self.stages, failed_stage=self.failed,
                     duration_ms=round((time.perf_counter() - self.started) * 1000, 1))


def _column(name):
    """A column by its exact name, also when the name has spaces or dots."""
    return F.col("`" + name.replace("`", "``") + "`")


@contextlib.contextmanager
def cobol_trace_action(name):
    """Traces a Spark action that runs after the MOVEs, because Spark can find an error only then.

    Example:
        with cobol_trace_action("write the claims file"):
            df.write.parquet(path)

    When the block fails, the log gets the error and the last cobol_move calls, and the original
    exception is raised again. With the mode OFF the block just runs.

    Args:
        name (str): A name for the action, used in the log.
    """
    if _trace_settings["mode"] == "OFF":
        yield
        return
    execution, started = uuid.uuid4().hex[:12], time.perf_counter()
    path, line, function = _callers(1)[0]
    _write_trace(logging.INFO, execution, "ACTION_START", action=name, path=path, line=line, function=function)
    status = "FAILED"
    try:
        yield
        status = "OK"
    except Exception as error:
        _write_trace(logging.ERROR, execution, "ACTION_FAILED", error, action=name, **_error_details(error),
                     recent_moves=list(_recent_moves))
        raise
    finally:
        _write_trace(logging.INFO, execution, "ACTION_END", action=name, status=status,
                     duration_ms=round((time.perf_counter() - started) * 1000, 1))


_trace_config_from_environment()


def cobol_move(df, target, value, when=None, within=()):
    """Runs MOVE value TO target, the COBOL way.

    Moving into a group also updates its items, and each group in within is rebuilt afterward
    so groups and their items always match.

    Args:
        df (DataFrame): The DataFrame holding the target, item and group columns.
        target (CobolField | CobolGroup): The receiving field or group.
        value (Column | CobolFigurative | Any): The value to move: a Column, a Python literal or
            a figurative (SPACES, ZEROS, LOW_VALUES, HIGH_VALUES).
        when (Column, optional): A condition. When given, rows where it is not true keep their
            old values (target, items and groups). Defaults to None.
        within (tuple): The CobolGroups holding target (innermost first) that the program reads
            whole. Defaults to ().

    Returns:
        DataFrame: df with target, its items and the within groups updated.
    """
    if logger.isEnabledFor(logging.DEBUG):
        if isinstance(value, CobolFigurative):
            names = {" ": "SPACES", "0": "ZEROS", "\x00": "LOW_VALUES", "\xff": "HIGH_VALUES"}
            value_kind = f"FIGURATIVE:{names.get(value.char, repr(value.char))}"
        elif isinstance(value, Column):
            value_kind = "COLUMN"
        else:
            value_kind = f"LITERAL:{type(value).__name__}"
        caller = sys._getframe(1)           # reads one frame, not the whole call stack
        logger.debug(
            "cobol_move | target=%s | target_type=%s | value_kind=%s | when=%s | within=%s | at=%s:%s",
            target.column, type(target).__name__, value_kind, when is not None,
            ":".join([str(len(within)), ",".join(group.column for group in within)]).rstrip(":"),
            caller.f_code.co_filename, caller.f_lineno)
    with _NO_TRACE if _trace_settings["mode"] == "OFF" else _MoveTrace(df, target, value, when, within) as trace:
        saved = "__cobol_move_when__"
        if when is not None:                # test the condition once, before anything changes
            df = trace.stage("SAVE_CONDITION", cobol_set, df, saved, when)
            when = F.col(saved)
        else:
            trace.skip("SAVE_CONDITION", "cobol_set", "no when condition")
        new_value = trace.stage("VALUE", cobol_value, target, value)
        df = trace.stage("SET_TARGET", cobol_set, df, target.column, new_value, when)
        if isinstance(target, CobolGroup):
            df = trace.stage("SPLIT_TARGET", cobol_split, df, target, when)
        else:
            trace.skip("SPLIT_TARGET", "cobol_split", "the target is a field, not a group")
        if not within:
            trace.skip("REBUILD_GROUPS", "cobol_bytes", "no parent groups in within")
        for group in within:
            text = trace.stage(f"REBUILD_BYTES {group.column}", cobol_bytes, group)
            df = trace.stage(f"REBUILD_SET {group.column}", cobol_set, df, group.column, text, when)
            if group.views:                 # read the REDEFINES again from the new bytes
                df = trace.stage(f"REBUILD_VIEWS {group.column}", cobol_split, df,
                                 CobolGroup(group.column, (), group.views), when)
            else:
                trace.skip(f"REBUILD_VIEWS {group.column}", "cobol_split", "the group has no REDEFINES")
        return trace.finish(df.drop(saved))

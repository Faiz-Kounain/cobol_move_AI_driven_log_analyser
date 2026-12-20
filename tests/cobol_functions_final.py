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

import inspect
import logging
import re
from dataclasses import dataclass, replace
from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, Window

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
        caller = inspect.stack()[1]
        logger.debug(
            "cobol_move | target=%s | target_type=%s | value_kind=%s | when=%s | within=%s | at=%s:%s",
            target.column, type(target).__name__, value_kind, when is not None,
            ":".join([str(len(within)), ",".join(group.column for group in within)]).rstrip(":"),
            caller.filename, caller.lineno)
    saved = "__cobol_move_when__"
    if when is not None:                    # test the condition once, before anything changes
        df = df.withColumn(saved, when)
        when = F.col(saved)
    df = cobol_set(df, target.column, cobol_value(target, value), when)
    if isinstance(target, CobolGroup):
        df = cobol_split(df, target, when)
    for group in within:
        df = cobol_set(df, group.column, cobol_bytes(group), when)
        if group.views:                     # read the REDEFINES again from the new bytes
            df = cobol_split(df, CobolGroup(group.column, (), group.views), when)
    return df.drop(saved)

"""Finds every MOVE in cobol_scripts/ and writes one row per receiving field to a CSV.

Usage:
    python analyze_cobol_moves.py

Reads the extracted programs (cobol_scripts/cobol) with their copybooks and DCLGENs expanded, and
writes cobol_move_inventory.csv next to this file. Nothing in cobol_scripts/ is changed.

Columns that need explaining:
    scenario: the kind of move. Moves with the same scenario follow the same COBOL rules.
    source_decl / target_decl: the field's declaration and where it was found. A name that could
        not be matched to one declaration is reported as UNRESOLVED or AMBIGUOUS, never dropped.
    condition: the IF / WHEN tests around the MOVE, outermost first.
"""

import csv
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field as dc_field
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE / "cobol_scripts"
OUTPUT = HERE / "cobol_move_inventory.csv"

TOKEN = re.compile(r"""==.*?==|[XNGxng]?'(?:[^']|'')*'|[XNGxng]?"(?:[^"]|"")*"|[():]|[^\s():'"]+""")
FIGURATIVES = {"SPACE": "SPACES", "SPACES": "SPACES", "ZERO": "ZEROS", "ZEROS": "ZEROS", "ZEROES": "ZEROS",
               "LOW-VALUE": "LOW-VALUES", "LOW-VALUES": "LOW-VALUES",
               "HIGH-VALUE": "HIGH-VALUES", "HIGH-VALUES": "HIGH-VALUES", "QUOTE": "QUOTES", "QUOTES": "QUOTES"}
VERBS = set("""ACCEPT ADD CALL CANCEL CLOSE COMPUTE CONTINUE DELETE DISPLAY DIVIDE ELSE END-IF END-EVALUATE
END-PERFORM END-READ END-WRITE END-CALL END-SEARCH END-STRING END-COMPUTE END-ADD EVALUATE EXEC EXIT GO GOBACK
IF INITIALIZE INSPECT MERGE MOVE MULTIPLY NEXT OPEN PERFORM READ RELEASE RETURN REWRITE SEARCH SET SORT START
STOP STRING SUBTRACT UNSTRING WHEN WRITE EJECT SKIP1 SKIP2 SKIP3 THEN AT NOT INVALID ON""".split())
USAGES = {"COMP": "COMP", "COMPUTATIONAL": "COMP", "COMP-4": "COMP", "BINARY": "COMP", "COMP-3": "COMP-3",
          "COMPUTATIONAL-3": "COMP-3", "PACKED-DECIMAL": "COMP-3", "COMP-1": "COMP-1", "COMP-2": "COMP-2",
          "INDEX": "INDEX", "POINTER": "POINTER"}


@dataclass
class Token:
    text: str
    file: str
    line: int
    area_a: bool = False
    end: bool = False        # a period follows


@dataclass
class Item:
    """One data description entry."""
    level: int
    name: str
    file: str
    line: int
    pic: str = ""
    usage: str = ""
    occurs: int = 1
    redefines: str = ""
    text: str = ""
    parent: object = None
    children: list = dc_field(default_factory=list)

    def chain(self):
        node = self.parent
        while node:
            yield node
            node = node.parent


def source_lines(path):
    """Yields (line number, area-A flag, continuation flag, code) for each line that is not a comment."""
    lines = path.read_text(encoding="latin-1").splitlines()
    stars = [sum(line[c:c + 1] == "*" for line in lines) for c in (0, 1, 6)]
    start = (0, 1, 6)[stars.index(max(stars))] if path.parent.name == "cobol" else 6
    for number, line in enumerate(lines, 1):
        indicator, code = line[start:start + 1], line[start + 1:start + 66]
        if indicator in ("*", "/", "D", "d") or not code.strip():
            continue
        yield number, bool(code[:4].strip()), indicator == "-", code


def tokenize(path):
    """Turns a source file into tokens, joining continued literals."""
    name = f"{path.parent.name}/{path.name}"
    logical = []
    for number, area_a, continued, code in source_lines(path):
        if continued and logical:
            rest = code.lstrip()
            previous = logical[-1][2]
            logical[-1][2] = previous + rest[1:] if rest[:1] in "'\"" else previous.rstrip() + rest
        else:
            logical.append([number, area_a, code])
    tokens = []
    for number, area_a, code in logical:
        for i, match in enumerate(TOKEN.finditer(code)):
            text = match.group()
            if text.upper().rstrip(".") in ("EJECT", "SKIP1", "SKIP2", "SKIP3"):      # listing control only
                continue
            if text in (".", ","):
                if text == "." and tokens:
                    tokens[-1].end = True
                continue
            end = False
            if text[0] not in "'\"=" and text[-1] not in "'\"=":
                end = text.endswith(".")
                text = text.rstrip(".,;")
                text = text.upper()
            if text:
                tokens.append(Token(text, name, number, area_a and i == 0, end))
            elif end and tokens:
                tokens[-1].end = True
    return tokens


MEMBERS = {p.name.upper(): p for folder in ("dclgens", "copybooks") for p in (SCRIPTS / folder).iterdir()}
DCLGENS = {p.name.upper(): p for p in (SCRIPTS / "dclgens").iterdir()}


def expand(tokens, missing, depth=0):
    """Replaces COPY and EXEC SQL INCLUDE by the member's tokens and drops other EXEC blocks."""
    out, i = [], 0
    while i < len(tokens):
        token = tokens[i]
        if token.text == "COPY" and i + 1 < len(tokens):
            member = tokens[i + 1].text
            j = i + 1
            while j < len(tokens) and not tokens[j].end:
                j += 1
            if member not in MEMBERS:
                missing.add(member)
            else:
                body = expand(tokenize(MEMBERS[member]), missing, depth + 1)
                pairs = [t.text.strip("= ").split() for t in tokens[i + 2:j + 1] if t.text.startswith("==")]
                for old, new in zip(pairs[::2], pairs[1::2]):
                    body = replace(body, [w.rstrip(".") for w in old], [w.rstrip(".") for w in new])
                if out and body:
                    out[-1].end = out[-1].end or body[0].text.isdigit()
                out.extend(body)
            i = j + 1
        elif token.text == "EXEC":
            j = i
            while j < len(tokens) and tokens[j].text != "END-EXEC":
                j += 1
            words = [t.text for t in tokens[i:j]]
            if len(words) > 3 and words[2] == "INCLUDE":
                member = words[3]
                if member in MEMBERS:
                    out.extend(expand(tokenize(MEMBERS[member]), missing, depth + 1))
                else:
                    missing.add(member)
            elif j < len(tokens) and tokens[j].end and out:
                out[-1].end = True
            i = j + 1
        else:
            out.append(token)
            i += 1
    return out


def replace(body, old, new):
    """COPY REPLACING ==old== BY ==new==."""
    out, i, n = [], 0, len(old)
    while i < len(body):
        if n and [t.text for t in body[i:i + n]] == old:
            out.extend(Token(w, body[i].file, body[i].line, False, False) for w in new)
            if out and new:
                out[-1].end = body[i + n - 1].end
            i += n
        else:
            out.append(body[i])
            i += 1
    return out


def data_items(tokens):
    """Builds the program's data items, with parents, from its DATA DIVISION tokens."""
    items, stack, i = [], [], 0
    while i < len(tokens):
        if not re.fullmatch(r"\d{1,2}", tokens[i].text) or (i and not tokens[i - 1].end):
            i += 1
            continue
        j = i
        while j < len(tokens) - 1 and not tokens[j].end:
            j += 1
        entry = tokens[i:j + 1]
        words = [t.text for t in entry]
        i = j + 1
        level = int(words[0])
        if level in (66, 88) or not (level <= 49 or level == 77):
            continue
        clause = {"PIC", "PICTURE", "REDEFINES", "OCCURS", "VALUE", "VALUES", "USAGE", "IS", "SYNC", "INDEXED",
                  "EXTERNAL", "GLOBAL", "JUSTIFIED", "JUST", "BLANK"} | set(USAGES)
        name = words[1] if len(words) > 1 and words[1] not in clause else "FILLER"
        item = Item(level, name, entry[0].file, entry[0].line)
        k = 1
        while k < len(words):
            w = words[k]
            if w in ("VALUE", "VALUES"):
                k += 1
                continue
            if w in ("PIC", "PICTURE"):
                k += 2 if words[k + 1] == "IS" else 1
                pic = words[k]
                while k + 1 < len(words) and words[k + 1] == "(":       # PIC X(05) is four tokens
                    pic += "".join(words[k + 1:k + 4])
                    k += 3
                    if k + 1 < len(words) and re.fullmatch(r"[-+9VXAZBPSCRD.,*$/0]+", words[k + 1]) \
                            and entry[k + 1].line == entry[k].line and words[k + 1] not in ("0",):
                        pic += words[k + 1]
                        k += 1
                item.pic = pic
            elif w == "REDEFINES":
                item.redefines = words[k + 1]
                k += 1
            elif w == "OCCURS":
                item.occurs = int(words[k + 1]) if words[k + 1].isdigit() else 1
                k += 1
            elif w in USAGES:
                item.usage = USAGES[w]
            k += 1
        item.text = re.sub(r"\s*([()])\s*", r"\1", " ".join(words))
        if level in (1, 77):
            stack = []
        while stack and stack[-1].level >= level:
            stack.pop()
        if stack:
            item.parent = stack[-1]
            stack[-1].children.append(item)
            if stack[-1].usage and not item.usage:
                item.usage = stack[-1].usage
        stack.append(item)
        items.append(item)
    return items


def picture(item):
    """Returns (kind, length, integer digits, decimals, signed) of an item."""
    if item.children:
        return "GROUP", size(item), 0, 0, False
    pic = re.sub(r"(.)\((\d+)\)", lambda m: m.group(1) * int(m.group(2)), item.pic)
    if not pic:
        return ("INDEX" if item.usage == "INDEX" else "FLOAT" if item.usage else "UNKNOWN"), 0, 0, 0, False
    if re.fullmatch(r"S?[9VP]+", pic):
        whole, _, part = pic.lstrip("S").partition("V")
        return "NUM", whole.count("9") + part.count("9"), whole.count("9"), part.count("9"), pic.startswith("S")
    if re.fullmatch(r"A+", pic) or re.fullmatch(r"[XA9]+", pic):
        return "ALPHA", len(pic), 0, 0, False
    if "X" in pic or "A" in pic:
        return "ALPHA-EDITED", len(pic), 0, 0, False
    digits = pic.replace("CR", "").replace("DB", "")
    part = re.split(r"[V.]", digits)[1] if re.search(r"[V.]", digits) else ""
    return "NUM-EDITED", len(pic.replace("V", "")), 0, len(re.findall(r"[9Z*+$-]", part)), bool(re.search(r"[-+]|CR|DB", pic))


def storage(item):
    kind, length, whole, part, signed = picture(item)
    if kind == "NUM" and item.usage == "COMP-3":
        return length // 2 + 1
    if kind == "NUM" and item.usage == "COMP":
        return 2 if length <= 4 else 4 if length <= 9 else 8
    return length


def size(item):
    if not item.children:
        return storage(item)
    return sum(size(c) * c.occurs for c in item.children if not c.redefines)


def operand(tokens, i):
    """Reads one MOVE operand from tokens[i]; returns (dict, next index)."""
    text = tokens[i].text
    op = {"text": text, "kind": "ID", "quals": [], "subscript": "", "refmod": "", "name": text}
    if text == "ALL" and i + 1 < len(tokens):
        return {**op, "kind": "ALL", "text": f"ALL {tokens[i + 1].text}", "name": tokens[i + 1].text}, i + 2
    if text in ("LENGTH", "ADDRESS") and tokens[i + 1].text == "OF":
        inner, j = operand(tokens, i + 2)
        return {**op, "kind": "SPECIAL", "text": f"{text} OF {inner['text']}", "name": text}, j
    if text in FIGURATIVES:
        return {**op, "kind": "FIG", "name": FIGURATIVES[text]}, i + 1
    if text[0] in "'\"" or text[-1] in "'\"":
        return {**op, "kind": "STR"}, i + 1
    if re.fullmatch(r"[-+]?\d*\.?\d+", text):
        return {**op, "kind": "LITNUM"}, i + 1
    if text == "FUNCTION":
        op["kind"], op["name"] = "SPECIAL", f"FUNCTION {tokens[i + 1].text}"
        op["text"] = op["name"]
        i += 1
    i += 1
    while i < len(tokens) and not tokens[i - 1].end:
        if tokens[i].text in ("OF", "IN"):
            op["quals"].append(tokens[i + 1].text)
            op["text"] += f" OF {tokens[i + 1].text}"
            i += 2
        elif tokens[i].text == "(":
            depth, j = 0, i
            while j < len(tokens):
                depth += {"(": 1, ")": -1}.get(tokens[j].text, 0)
                j += 1
                if depth == 0:
                    break
            inside = " ".join(t.text for t in tokens[i + 1:j - 1])
            op["refmod" if ":" in inside else "subscript"] = inside
            op["text"] += f" ({inside})"
            i = j
        else:
            break
    return op, i


SPECIAL_REGISTERS = {"RETURN-CODE": "PIC S9(4) COMP (special register)",
                     "SORT-RETURN": "PIC S9(4) COMP (special register)",
                     "SORT-CORE-SIZE": "PIC S9(8) COMP (special register)", "TALLY": "PIC 9(5) COMP (special register)",
                     "DATE": "special register", "CURRENT-DATE": "PIC X(8) (special register)",
                     "WHEN-COMPILED": "PIC X(16) (special register)"}


def describe(op, by_name):
    """Returns (scenario part, declaration text, picture tuple or None, item or None)."""
    kind = op["kind"]
    if kind == "FIG":
        return op["name"], "figurative constant", None, None
    if kind == "ALL":
        return "ALL-LITERAL", "ALL literal", None, None
    if kind == "SPECIAL":
        return op["name"].split("(")[0], "function or special register", None, None
    if kind == "STR":
        value = op["text"][1:-1]
        return ("STRING-LITERAL" if not value.strip().isdigit() or value != value.strip() else "DIGIT-STRING-LITERAL"), \
            "literal", ("STR", len(value), 0, 0, False), None
    if kind == "LITNUM":
        whole, _, part = op["text"].lstrip("+-").partition(".")
        return "NUMERIC-LITERAL", "literal", ("LITNUM", len(whole + part), len(whole), len(part), op["text"][0] == "-"), None
    found = [i for i in by_name.get(op["name"], []) if all(q in [p.name for p in i.chain()] for q in op["quals"])]
    if not found:
        if op["name"] in SPECIAL_REGISTERS:
            return "SPECIAL-REGISTER", SPECIAL_REGISTERS[op["name"]], None, None
        return "UNRESOLVED", "UNRESOLVED", None, None
    shapes = {(picture(i), i.usage) for i in found}
    item = found[0]
    note = "" if len(found) == 1 else f" [AMBIGUOUS: {len(found)} declarations]" if len(shapes) > 1 else ""
    pic = picture(item)
    label = pic[0]
    if op["refmod"]:
        label = "ALPHA(refmod)"
    elif label == "NUM":
        label = f"NUM{'-SIGNED' if pic[4] else ''}{'-DECIMAL' if pic[3] else ''}"
    decl = f"{item.text} [{item.file}:{item.line}]{note}"
    return label, decl, pic, item


def relation(op_s, s, op_t, t):
    """Says how the sizes compare, which decides padding and truncation."""
    if not s or not t or op_s["refmod"] or op_t["refmod"]:
        return ""
    numeric = {"NUM", "LITNUM"}
    if s[0] in numeric and t[0] in numeric:
        whole = "cut-left" if s[2] > t[2] else "fits"
        part = "cut-decimals" if s[3] > t[3] else ""
        sign = "sign-lost" if s[4] and not t[4] else ""
        return "+".join(x for x in (whole, part, sign) if x)
    if t[0] in ("GROUP", "ALPHA") and s[1] and t[1]:
        return "pad" if s[1] < t[1] else "cut" if s[1] > t[1] else "equal"
    return ""


def analyse(path):
    """Returns (rows, missing members) for one program."""
    missing = set()
    tokens = expand(tokenize(path), missing)
    split = next((i for i, t in enumerate(tokens) if t.text == "PROCEDURE" and tokens[i + 1].text == "DIVISION"), len(tokens))
    by_name = defaultdict(list)
    for item in data_items(tokens[:split]):
        by_name[item.name].append(item)
    rows, paragraph, conditions, i = [], "", [], split
    while i < len(tokens):
        token = tokens[i]
        new_sentence = i == 0 or tokens[i - 1].end
        if new_sentence:
            conditions = []
            if token.area_a and token.text != "PROCEDURE" and token.text not in VERBS:
                paragraph = token.text
        if token.text in ("IF", "WHEN"):
            j = i + 1
            while j < len(tokens) and tokens[j].text not in VERBS - {"NOT", "AT", "ON"} and not tokens[j - 1].end:
                j += 1
            test = " ".join(t.text for t in tokens[i + 1:j])
            if token.text == "WHEN" and conditions and conditions[-1].startswith("WHEN"):
                conditions.pop()
            conditions.append(f"{token.text} {test}")
            i = max(j, i + 1)
            continue
        if token.text == "ELSE" and conditions:
            conditions[-1] = f"ELSE of ({conditions[-1]})"
        elif token.text == "END-IF" and conditions:
            conditions.pop()
        elif token.text == "END-EVALUATE" and conditions:
            conditions.pop()
        if token.text != "MOVE":
            i += 1
            continue
        corresponding = tokens[i + 1].text in ("CORRESPONDING", "CORR")
        source, j = operand(tokens, i + 1 + corresponding)
        if j >= len(tokens) or tokens[j].text != "TO":
            rows.append({"file": token.file, "line": token.line, "program": path.name, "statement": "UNPARSED: " +
                         " ".join(t.text for t in tokens[i:i + 8]), "scenario": "UNPARSED"})
            i += 1
            continue
        targets, j = [], j + 1
        while j < len(tokens) and tokens[j].text not in VERBS and (not tokens[j - 1].end or not targets):
            target, j = operand(tokens, j)
            targets.append(target)
            if tokens[j - 1].end:
                break
        statement = f"MOVE {'CORRESPONDING ' * corresponding}{source['text']} TO {' '.join(t['text'] for t in targets)}"
        s_label, s_decl, s_pic, s_item = describe(source, by_name)
        for target in targets:
            t_label, t_decl, t_pic, t_item = describe(target, by_name)
            rel = relation(source, s_pic, target, t_pic)
            rows.append({
                "file": token.file, "line": token.line, "program": path.name, "paragraph": paragraph,
                "statement": statement, "source": source["text"], "target": target["text"],
                "scenario": f"{'CORRESPONDING ' * corresponding}{s_label} -> {t_label}" + (f" [{rel}]" if rel else ""),
                "source_decl": s_decl, "target_decl": t_decl,
                "source_usage": (s_item.usage or "DISPLAY") if s_item and not s_item.children else "",
                "target_usage": (t_item.usage or "DISPLAY") if t_item and not t_item.children else "",
                "source_length": s_pic[1] if s_pic else "", "target_length": t_pic[1] if t_pic else "",
                "targets_in_statement": len(targets),
                "target_group": " < ".join(p.name for p in t_item.chain()) if t_item else "",
                "condition": " AND ".join(conditions),
            })
        i = j
    return rows, missing


def main():
    rows, missing = [], {}
    for path in sorted((SCRIPTS / "cobol").iterdir()):
        found, gone = analyse(path)
        rows += found
        if gone:
            missing[path.name] = sorted(gone)
    unique = {(r["file"], r["line"], r["statement"], r.get("target"), r["scenario"]): r for r in rows}
    columns = ["file", "line", "program", "paragraph", "statement", "source", "target", "scenario", "source_decl",
               "target_decl", "source_usage", "target_usage", "source_length", "target_length",
               "targets_in_statement", "target_group", "condition"]
    with OUTPUT.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, columns)
        writer.writeheader()
        writer.writerows(unique.values())
    statements = {(r["file"], r["line"], r["statement"]) for r in unique.values()}
    print(f"{len(statements)} MOVE statements, {len(unique)} source-to-target moves -> {OUTPUT.name}")
    print("Members not found:", missing or "none")
    for scenario, count in Counter(r["scenario"] for r in unique.values()).most_common():
        print(f"{count:6}  {scenario}")


if __name__ == "__main__":
    main()

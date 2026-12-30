"""Generate RFC 3454 character classes from Python's Unicode 3.2 tables."""
from pathlib import Path
import stringprep


def pattern(*names):
    tables = [getattr(stringprep, "in_table_" + name) for name in names]
    ranges = []
    for point in range(0x110000):
        if any(table(chr(point)) for table in tables):
            if ranges and ranges[-1][1] == point - 1:
                ranges[-1][1] = point
            else:
                ranges.append([point, point])

    def escape(point):
        return r"\u{%x}" % point

    return "".join(escape(a) + ("-" + escape(b) if a < b else "") for a, b in ranges)


classes = {
    "space": ["c12"],
    "ignored": ["b1"],
    "unassigned": ["a1"],
    "prohibited": ["c12", "c21", "c22", "c3", "c4", "c5", "c6", "c7", "c8", "c9"],
    "right": ["d1"],
    "left": ["d2"],
}
lines = ["// RFC 3454 Unicode 3.2 tables. Regenerate with python3 scripts/saslprep.py."]
for name, tables in classes.items():
    flags = "gu" if name in ("space", "ignored") else "u"
    lines.append(f"export const {name} = /[{pattern(*tables)}]/{flags}")
Path("src/security/saslprep-tables.ts").write_text("\n".join(lines) + "\n")

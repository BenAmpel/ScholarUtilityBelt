#!/usr/bin/env python3
"""Build src/data/kci2025.txt.gz from the Korean Research Foundation's KCI journal file.

Source: https://www.data.go.kr/data/3049043/fileData.do (file dated 25 August 2025, use unrestricted).
The download is untrusted data: run isolated, with the CSV as an argument.

    python3 -I scripts/build_kci.py /path/to/kci.csv

Writes one "status<TAB>Korean name<TAB>foreign name" line per journal, status E (excellent), L (listed) or
C (candidate). scripts/kci-filter.mjs (run from here, needs Node) blanks English names that are ambiguous.
"""
import collections
import csv
import gzip
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "src" / "data" / "kci2025.txt.gz"
STATUS = {"우수등재": "E", "등재": "L", "등재후보": "C"}
EXPECTED = {"E": 67, "L": 2599, "C": 222}
KOREAN, FOREIGN, GRADE = "학술지명(국문)", "학술지명(외국어)", "등재 구분"


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: python3 -I scripts/build_kci.py <kci.csv>", file=sys.stderr)
        return 2
    with open(sys.argv[1], encoding="cp949", newline="") as f:
        reader = csv.DictReader(f)
        missing = {KOREAN, FOREIGN, GRADE} - set(reader.fieldnames or [])
        if missing:
            sys.exit(f"columns missing: {sorted(missing)}")
        rows = []
        for r in reader:
            clean = lambda v: " ".join((v or "").split())
            rows.append([STATUS[clean(r[GRADE])], clean(r[KOREAN]), clean(r[FOREIGN])])
    found = dict(collections.Counter(r[0] for r in rows))
    if found != EXPECTED:
        sys.exit(f"status counts changed: {found}; check the file, then update EXPECTED and the edition")
    out = subprocess.run(
        ["node", "--import", "./tests/register-loader.mjs", "scripts/kci-filter.mjs"],
        input=json.dumps(rows), capture_output=True, text=True, check=True, cwd=ROOT,
    )
    result = json.loads(out.stdout)
    body = "".join("\t".join(r) + "\n" for r in result["rows"])
    OUT.write_bytes(gzip.compress(body.encode("utf-8"), compresslevel=9, mtime=0))
    print(json.dumps(result["counts"]))
    print(f"wrote {OUT.relative_to(ROOT)} ({OUT.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Build src/data/tssci2025.txt.gz from Taiwan's core journal page.

Source: https://www.hss.ntu.edu.tw/zh-tw/thcitssci/50 (Research Institute for the Humanities and Social Sciences, NSTC),
saved as HTML. It lists every core journal in force, from three yearly reviews. The page is untrusted data: run isolated.

    python3 -I scripts/build_tssci.py /path/to/page.html

Writes one "code<TAB>name<TAB>name..." line per journal. The code is the index (S = TSSCI, H = THCI, B = both) and the
tier (1 or 2). Names in scripts/tssci-shared-names.txt are left out. Each field's list lasts three years: the 2023
review (literature, linguistics, history, philosophy) ends on 31 December 2026, so rebuild when the next one is out.
"""
import collections
import gzip
import html
import pathlib
import re
import sys
import unicodedata

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "src" / "data" / "tssci2025.txt.gz"
SHARED = ROOT / "scripts" / "tssci-shared-names.txt"
TIER = {"第一級": "1", "第二級": "2"}
EXPECTED = {"S1": 62, "S2": 49, "H1": 41, "H2": 36, "B1": 2, "B2": 6}
# The page's slips and a change of title, each checked in the institute's PDF of that year's list.
ALSO = {
    "永續人力資源管理學報": ["人力資源管理學報"],
    "科學教育學刊": ["Contemporary Journal of Science Education"],
    "中華體育季刊": ["Quarterly of Chinese Physical Education"],
    "IJDMD國際數位媒體設計學刊": ["國際數位媒體設計學刊"],
}
SLIPS = {"Quarterly of Chinese Physical"}


def key(name: str) -> str:
    text = unicodedata.normalize("NFKC", name).lower().replace("臺", "台").replace("&", "and")
    return "".join(c for c in text if c.isalnum())


def clean(name: str) -> str:
    name = re.sub(r"\s*EN$", "", name).strip()
    whole = re.fullmatch(r"（(.*)）", name)
    name = whole[1] if whole else re.sub(r"（.*?）$", "", name)
    return name.replace("’", "'").strip()


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: python3 -I scripts/build_tssci.py <page.html>", file=sys.stderr)
        return 2
    page = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
    shared = {key(l) for l in SHARED.read_text(encoding="utf-8").splitlines() if l and not l.startswith("#")}
    used, rows, counts, nameless = set(), [], collections.Counter(), []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", page, re.S):
        cells = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
        if not cells:
            continue
        lines = lambda cell: [t for t in (" ".join(html.unescape(re.sub(r"<[^>]+>", "", p)).split())
                                          for p in re.split(r"<br\s*/?>|</p>|</div>|\n", cell)) if t]
        *indexes, tier = lines(cells[4])
        code = {("TSSCI",): "S", ("THCI",): "H", ("THCI", "TSSCI"): "B"}[tuple(indexes)] + TIER[tier]
        counts[code] += 1
        names = [clean(n) for n in lines(cells[2])]
        names = [n for n in names if n not in SLIPS] + [a for n in names for a in ALSO.get(n, [])]
        used |= {key(n) for n in names} & shared
        kept = [n for n in names if key(n) not in shared]
        if kept:
            rows.append("\t".join([code, *kept]))
        else:
            nameless.append(names)
    if dict(counts) != EXPECTED:
        sys.exit(f"counts changed: {dict(counts)}; check the page, then update EXPECTED and the edition")
    if shared - used:
        sys.exit(f"names in {SHARED.name} that no journal has: {sorted(shared - used)}")
    OUT.write_bytes(gzip.compress(("\n".join(rows) + "\n").encode("utf-8"), compresslevel=9, mtime=0))
    print(f"{sum(counts.values())} journals, {len(rows)} with a usable name; left out: {nameless}")
    print(f"wrote {OUT.relative_to(ROOT)} ({OUT.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""
Build src/data/ccf_ranks.csv from CCF's 7th edition list (2026).

  python3 -I scripts/build_ccf.py OFFICIAL.txt TABLE.html

OFFICIAL.txt  the text of CCF's official PDF, one "=== PAGE n" line before each page. The notice that links it:
              https://www.ccf.org.cn/Academic_Evaluation/By_category/2026-03-31/870181.shtml
              (published March 31, 2026; the file was corrected on April 9, 2026).
TABLE.html    https://ccf.atom.im/, the same list as an HTML table. A PDF table loses its columns when read as text, so
              names are taken from here, and every one is then checked against the official text.

Stops without writing when a group (field, kind, category) has another number of rows than the PDF, or when a name or
an abbreviation in the table is not in the PDF's text for that group.
"""
import html
import re
import sys
import unicodedata
from collections import defaultdict
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "src" / "data" / "ccf_ranks.csv"
FIELDS = [
    "计算机体系结构/并行与分布计算/存储系统", "计算机网络", "网络与信息安全", "软件工程/系统软件/程序设计语言",
    "数据库/数据挖掘/内容检索", "计算机科学理论", "计算机图形学与多媒体", "人工智能", "人机交互与普适计算", "交叉/综合/新兴",
]
JOURNAL, CONFERENCE = "期刊", "会议"

# (table name, kind) -> the name in the PDF. The table has these wrong, or without their spaces.
PDF_NAME = {
    ("The Web Conference", JOURNAL): "World Wide Web",
    ("The Journal of Grid computing", JOURNAL): "Journal of Grid Computing",
    ("IEEE International Conference on P2P Computing", CONFERENCE): "IEEE International Conference on Peer-to-Peer Computing",
    ("IEEE/RSJ International Conference on Intelligent Robots and Systems", CONFERENCE): "IEEE\\RSJ International Conference on Intelligent Robots and Systems",
    ("International Conference on Verification,Model Checking, and Abstract Interpretation", CONFERENCE): "International Conference on Verification, Model Checking and Abstract Interpretation",
    ("Hot Topics in Storage and File Systems", CONFERENCE): "HotStorage",
}
SPACES = [
    ("ApplicationsSymposium", "Applications Symposium"), ("andSimulation", "and Simulation"), ("NetworkManagement", "Network Management"),
    ("AustralasiaConferenceonInformation SecurityandPrivacy", "Australasia Conference on Information Security and Privacy"),
    ("VulnerabilityAssessment", "Vulnerability Assessment"), ("andTools", "and Tools"), ("DatabaseTechnology", "Database Technology"),
    ("DataSystems", "Data Systems"), ("andDatabases", "and Databases"), ("andStatistical", "and Statistical"),
    ("Multimedia& Expo", "Multimedia & Expo"), ("ArtificialIntelligence", "Artificial Intelligence"), ("AutomaticFace", "Automatic Face"),
    ("onInteractive", "on Interactive"), ("Associationfor", "Association for"), ("inComputational", "in Computational"),
    ("onBiometrics", "on Biometrics"), ("Computing:Networking", "Computing: Networking"), ("’", "'"),
]
# Names the PDF itself gives as the former name (原 ...), and names a citation uses for a venue whose official title is
# too short or too general to be told apart from a journal.
ALSO = {
    ("The Web Conference", CONFERENCE): ["International World Wide Web Conference"],
    ("ACM Conference on Computer Supported Cooperative Work and Social Computing", CONFERENCE): ["ACM Conference on Computer Supported Cooperative Work"],
    ("IEEE Transactions on Neural Networks and learning systems", JOURNAL): ["IEEE Transactions on Neural Networks"],
    ("IEEE Transactions on Networking", JOURNAL): ["IEEE/ACM Transactions on Networking"],
    ("IEEE Transactions on Audio, Speech and Language Processing", JOURNAL): ["IEEE/ACM Transactions on Audio, Speech and Language Processing"],
    ("ACM SIGOPS Annual Technical Conference", CONFERENCE): ["USENIX Annual Technical Conference", "USENIX ATC"],
    ("HotStorage", CONFERENCE): ["Workshop on Hot Topics in Storage and File Systems"],
    ("Discover Computing", JOURNAL): ["Information Retrieval Journal"],
    ("ENGINEERING Information Technology & Electronic Engineering", JOURNAL): ["Frontiers of Information Technology & Electronic Engineering", "FITEE"],
    ("International Conference on Computer Animation, Social Agents, and Extended Reality", CONFERENCE): ["International Conference on Computer Animation and Social Agents", "CASA"],
    ("IEEE Conference on Virtual Reality and 3D User Interfaces", CONFERENCE): ["IEEE Virtual Reality"],
    ("International Conference on Formal Structures for Computation and Deduction", CONFERENCE): ["International Conference on Rewriting Techniques and Applications", "RTA"],
}
# CORE words these conferences another way ("Advances in Neural Information Processing Systems"), and papers are cited under
# both. Read one by one in December 2026: each is the same conference. Left out on purpose: WISA (CORE's is Information
# Security Applications, CCF's is Web Information Systems), APWeb (CORE has only its successor's name) and CRYPTO (CORE's
# "Advances in Cryptology" is also what EUROCRYPT and ASIACRYPT call their proceedings).
SAME_IN_CORE = """
  PPoPP EuroSys ASPLOS HPDC NSDI EUROCRYPT ASE SIGMOD VLDB CAV SIGGRAPH AAAI ACL NeurIPS CHI
  Euro-Par SIGMETRICS PACT Performance IPSN MobiHoc NOSSDAV SRDS CHES RAID PKC ICFP VMCAI SAS PODS ECML-PKDD EDBT WISE CADE
  COCOON EuroVis SPM COLT EMNLP UAI AAMAS NAACL MobileHCI GROUP RECOMB ISMB MICCAI
  SYSTOR HiPC CASES FPL MASCOTS GLOBECOM ICCCN IM FORTE MSWiM AsiaCCS DRM IH&MMSec ACISP DIMVA Inscrypt SecureComm CT-RSA PASTE
  ICSSP QRS MSR REFSQ TASE ER DEXA SSDBM IPCO MFCS STACS MMAsia VRST GMP MMM GECCO ALT ILP DIS GPC CollaborateCom INTERACT
  MobiQuitous AVI SIGSPATIAL AMIA COSIT
""".split()
# The PDF calls both the journal (B) and the conference (C) "Computational Visual Media".
WRITE_AS = {("Computational Visual Media", CONFERENCE): "International Conference on Computational Visual Media"}


def squash(s):
    return re.sub(r"[\s\-‐–—]+", "", unicodedata.normalize("NFKC", s)).lower().replace("’", "'")


def text(cell):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", cell))).strip()


def letters(acronym):
    return re.sub(r"[^a-z0-9]", "", acronym.lower())


def core_names():
    """acronym -> the titles CORE and ICORE list under it"""
    names = defaultdict(list)
    for file in ("core_icore2026.csv", "core_portal_ranks.csv"):
        for line in (OUT.parent / file).read_text(encoding="utf-8").splitlines():
            title, *others = line.rpartition(",")[0].strip('" ').split("|")
            title = re.sub(r"\s*\([^()]*\)", "", title).strip()
            for short in others:
                if title and title not in names[letters(short)]:
                    names[letters(short)].append(title)
    return names


def official_groups(raw):
    """(field, kind, category) -> the PDF's text for it. Each group starts with a "A 类 序号" heading on a new page."""
    groups, field, kind = {}, 0, None
    at = None
    for page in unicodedata.normalize("NFKC", raw).split("=== PAGE")[2:]:  # the first page is the cover
        flat = page.replace("\n", " ")
        if m := re.search(r"国际学术(期刊|会议)\s*\(", flat):
            kind = m[1]
        if m := re.search(r"([ABC])\s*类\s*序", flat):
            if m[1] == "A" and kind == JOURNAL:
                field += 1
            at = (FIELDS[field - 1], kind, m[1])
            groups[at] = ""
        groups[at] += flat
    return groups


def table_rows(raw):
    for tr in re.findall(r'<tr class="item".*?</tr>', raw, re.S):
        short, name, rank, kind, field = [text(c) for c in re.findall(r"<td>(.*?)</td>", tr, re.S)]
        name = PDF_NAME.get((name, kind), name)
        for bad, good in SPACES:
            name = name.replace(bad, good)
        yield (field, kind, rank), short, re.sub(r",(?=[A-Za-z])", ", ", name)


def main(official, table):
    groups = official_groups(Path(official).read_text(encoding="utf-8"))
    rows = defaultdict(list)
    for group, short, name in table_rows(Path(table).read_text(encoding="utf-8")):
        rows[group].append((short, name))
    problems = [f"group only in one source: {g}" for g in set(groups) ^ set(rows)]
    for g, listed in rows.items():
        numbers = {int(n) for n in re.findall(r"(?<![\w/.:\-])(\d{1,2})(?=\s)", groups.get(g, ""))}
        count = next(n for n in range(100) if n + 1 not in numbers)
        if count != len(listed):
            problems.append(f"{g}: {count} rows in the PDF, {len(listed)} in the table")
        flat = squash(groups.get(g, ""))
        for short, name in listed:
            # A name that runs over a page or column break is in the PDF in two pieces.
            words = name.split()
            pieces = [[" ".join(words[:i]), " ".join(words[i:])] for i in range(len(words), 0, -1)]
            if not any(all(squash(p) in flat for p in two) for two in pieces) or squash(short) not in flat:
                problems.append(f"{g}: not in the PDF: {short} | {name}")
    if problems:
        sys.exit("\n".join(problems))

    core, used = core_names(), set()
    out = {CONFERENCE: {}, JOURNAL: {}}
    for g in sorted(rows, key=lambda g: g[2]):
        for short, name in sorted(rows[g], key=lambda r: r[1].lower()):
            names = [WRITE_AS.get((name, g[1]), name).replace("\\", "/"), short, *ALSO.get((name, g[1]), [])]
            if g[1] == CONFERENCE and short in SAME_IN_CORE:
                used.add(short)
                names += core[letters(short)]
            line = "|".join(dict.fromkeys(n for n in names if n))
            if out[g[1]].setdefault(line, g[2]) != g[2]:
                sys.exit(f"two ranks for {line}")
    if unknown := [a for a in SAME_IN_CORE if a not in used or not core[letters(a)]]:
        sys.exit(f"SAME_IN_CORE, but not in both lists: {unknown}")
    body = "".join(
        f"# {title}\n" + "".join(f'"{n}",{r}\n' if "," in n else f"{n},{r}\n" for n, r in out[kind].items())
        for title, kind in (("Conferences", CONFERENCE), ("Journals", JOURNAL))
    )
    OUT.write_text("Venue,Rank\n" + body, encoding="utf-8")
    print(f"{sum(map(len, rows.values()))} rows in the list, {len(out[CONFERENCE])} conferences and {len(out[JOURNAL])} journals written to {OUT.name}")


if __name__ == "__main__":
    main(*sys.argv[1:3])

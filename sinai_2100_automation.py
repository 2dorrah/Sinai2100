#!/usr/bin/env python3
"""
SINAI–SCROLLS–ORTHODOX 2100
Reproducible manuscript research automation.

Python: 3.10+
Dependencies: Python standard library only.

What it does
------------
1. Ingests user-provided transcription files from:
       sources/codex_sinaiticus/
       sources/dead_sea_scrolls/
       sources/orthodox_sources/
2. Extracts text from TXT, Markdown, HTML, XML, and TEI-like XML.
3. Records SHA-256 hashes, file provenance, and ingestion status.
4. Builds a searchable corpus and a cautious lexical comparison report.
5. Separates historical facts, interpretation, and the proposed 2100 vision.
6. Emits JSON, Markdown, CSV, and a machine-readable audit log.
7. Flags missing source collections and refuses to claim corpus completeness
   merely because a directory exists.

Important scholarly safeguards
------------------------------
- The Dead Sea Scrolls predate Codex Sinaiticus; they are not revisions of it.
- The program does not infer a common source or deliberate compromise.
- Similarity is a discovery aid, not proof of literary dependence.
- A transcription is not a substitute for checking manuscript images.
- Use only material you are permitted to download and process.
- No copyrighted database is scraped or bypassed by this program.

Run:
    python sinai_2100_automation.py init
    # Add licensed/open transcription files under sources/...
    python sinai_2100_automation.py build
    python sinai_2100_automation.py search "peace"
    python sinai_2100_automation.py compare --left codex_sinaiticus --right dead_sea_scrolls
"""

from __future__ import annotations

import argparse
import csv
import difflib
import hashlib
import html
import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
SOURCES = ROOT / "sources"
OUTPUT = ROOT / "output"
AUDIT = OUTPUT / "audit.jsonl"

COLLECTIONS = {
    "codex_sinaiticus": {
        "directory": SOURCES / "codex_sinaiticus",
        "label": "Codex Sinaiticus",
        "period": "Generally dated to the middle of the fourth century CE",
        "tradition": "Early Christian; Greek biblical codex",
        "historical_note": (
            "A Greek Christian biblical codex. Surviving portions are held "
            "by the British Library, Leipzig University Library, the "
            "National Library of Russia, and Saint Catherine's Monastery."
        ),
        "reference": "https://www.codexsinaiticus.org/en/project/history.aspx",
    },
    "dead_sea_scrolls": {
        "directory": SOURCES / "dead_sea_scrolls",
        "label": "Dead Sea Scrolls",
        "period": "Approximately third century BCE to first century CE",
        "tradition": "Ancient Jewish manuscripts in Hebrew, Aramaic, and Greek",
        "historical_note": (
            "A diverse collection of Jewish manuscripts, including biblical "
            "and non-biblical works. They predate Codex Sinaiticus and are "
            "not revisions of that fourth-century codex."
        ),
        "reference": "https://www.deadseascrolls.org.il/",
    },
    "orthodox_sources": {
        "directory": SOURCES / "orthodox_sources",
        "label": "Orthodox historical and theological sources",
        "period": "Multiple periods; date each source individually",
        "tradition": "Eastern Orthodox history and theology",
        "historical_note": (
            "A research category, not a single manuscript or unified text. "
            "Record author, institution, date, and jurisdiction for each item."
        ),
        "reference": "https://www.oca.org/orthodoxy/the-orthodox-faith",
    },
}

SUPPORTED = {".txt", ".md", ".html", ".htm", ".xml", ".tei"}
STOPWORDS = set("""
a an and are as at be been but by for from had has have he her hers him
his i in into is it its me my of on or our ours she that the their them
there these they this those to was we were what when where which who will
with you your yours not no nor if then than so such can could should would
""".split())

TIMELINE = [
    {
        "date": "3rd century BCE–1st century CE",
        "event": "Approximate period represented by the Dead Sea Scrolls.",
        "classification": "historical",
    },
    {
        "date": "Mid-4th century CE",
        "event": "Usual scholarly dating of Codex Sinaiticus.",
        "classification": "historical",
    },
    {
        "date": "1844, 1853, 1859",
        "event": "Tischendorf's visits to Saint Catherine's Monastery.",
        "classification": "historical",
    },
    {
        "date": "1933",
        "event": "The principal surviving portion was purchased by Britain.",
        "classification": "historical",
    },
    {
        "date": "1975",
        "event": "Additional fragments were found at Saint Catherine's.",
        "classification": "historical",
    },
    {
        "date": "2005",
        "event": "Four-institution partnership agreement for the Codex project.",
        "classification": "historical",
    },
    {
        "date": "2100",
        "event": "Proposed future horizon for a peace-centered Orthodox vision.",
        "classification": "proposal_not_prediction",
    },
]

PEACE_2100 = {
    "title": "A proposed Orthodox Christian vision for 2100",
    "status": "Theological proposal; not an official Church prophecy or decree",
    "center": "Jesus Christ",
    "principles": [
        "Love of God and neighbor",
        "Truthfulness and intellectual humility",
        "Repentance, forgiveness, and mercy",
        "Prayer, Scripture, Eucharistic life, and Holy Tradition",
        "Respect for human dignity and religious freedom",
        "Reconciliation without erasing genuine differences",
        "Care for the poor, vulnerable, and displaced",
        "Peaceful stewardship of science and artificial intelligence",
        "Preservation of manuscripts with transparent provenance",
        "Refusal to use fabricated history to justify hostility",
    ],
    "declaration": (
        "In 2100, let the relationship between humanity and Jesus Christ "
        "be lived through love, truth, mercy, repentance, prayer, and peace. "
        "Let ancient manuscripts be preserved with honesty; let differences "
        "be studied without distortion; and let religious conviction "
        "strengthen compassion rather than domination. This is a proposed "
        "statement of aspiration, not a prediction or an official declaration "
        "of any Orthodox jurisdiction."
    ),
}

HISTORICAL_REFERENCES = [
    {
        "title": "Codex Sinaiticus Project — History",
        "url": "https://www.codexsinaiticus.org/en/project/history.aspx",
        "supports": "Dating, modern history, and present manuscript locations.",
    },
    {
        "title": "Codex Sinaiticus Project — Transcription",
        "url": "https://codexsinaiticus.org/en/project/transcription.aspx",
        "supports": "Nature and scholarly method of electronic transcription.",
    },
    {
        "title": "Israel Antiquities Authority — Dead Sea Scrolls Digital Library",
        "url": "https://www.deadseascrolls.org.il/",
        "supports": "Manuscript images and collection research.",
    },
    {
        "title": "Dead Sea Scrolls Electronic Library, Brill",
        "url": "https://scholarlyeditions.brill.com/dsbo/",
        "supports": "Scholarly corpus description; access may require subscription.",
    },
    {
        "title": "Orthodox Church in America — The Orthodox Faith",
        "url": "https://www.oca.org/orthodoxy/the-orthodox-faith",
        "supports": "Introductory Orthodox theology and church history.",
    },
]

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

def audit(event: dict[str, Any]) -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    with AUDIT.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"timestamp": utc_now(), **event},
                                ensure_ascii=False) + "\n")

def strip_markup(raw: str, suffix: str) -> str:
    if suffix in {".xml", ".tei"}:
        # Extract text nodes while preserving their reading order.
        try:
            root = ET.fromstring(raw)
            return " ".join(t.strip() for t in root.itertext() if t.strip())
        except ET.ParseError:
            # Retain a recoverable plain-text view, but mark parse status later.
            raw = re.sub(r"<[^>]+>", " ", raw)
    elif suffix in {".html", ".htm"}:
        raw = re.sub(r"(?is)<(script|style).*?>.*?</\\1>", " ", raw)
        raw = re.sub(r"(?s)<[^>]+>", " ", raw)
    return html.unescape(raw)

def read_source(path: Path) -> tuple[str, str]:
    raw = path.read_text(encoding="utf-8", errors="replace")
    parse_status = "plain_text"
    if path.suffix.lower() in {".xml", ".tei"}:
        try:
            ET.fromstring(raw)
            parse_status = "xml_parsed"
        except ET.ParseError:
            parse_status = "xml_parse_warning_markup_stripped"
    elif path.suffix.lower() in {".html", ".htm"}:
        parse_status = "html_markup_stripped"
    return strip_markup(raw, path.suffix.lower()), parse_status

def tokenize(text: str) -> list[str]:
    # Unicode-aware words; keeps Greek/Hebrew/Aramaic letters.
    words = re.findall(r"[^\W\d_]+", text.casefold(), flags=re.UNICODE)
    return [w for w in words if len(w) > 1 and w not in STOPWORDS]

def init_project() -> None:
    for key, item in COLLECTIONS.items():
        item["directory"].mkdir(parents=True, exist_ok=True)
        readme = item["directory"] / "README_SOURCE.txt"
        if not readme.exists():
            readme.write_text(
                f"Place permitted {item['label']} transcription files here.\\n"
                "Include source title, editor, edition/version, URL or archive, "
                "access date, license/permission, language, and manuscript "
                "identifier in a companion metadata file where possible.\\n",
                encoding="utf-8",
            )
    OUTPUT.mkdir(parents=True, exist_ok=True)
    print(f"Project folders initialized under: {ROOT}")
    print("Add permitted source files, then run: python "
          "sinai_2100_automation.py build")

def ingest() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    records: list[dict[str, Any]] = []
    status: list[dict[str, Any]] = []

    for key, collection in COLLECTIONS.items():
        folder: Path = collection["directory"]
        files = sorted(
            p for p in folder.rglob("*")
            if p.is_file() and p.suffix.lower() in SUPPORTED
            and p.name.lower() != "readme_source.txt"
        )
        count = 0
        for path in files:
            text, parse_status = read_source(path)
            rel = str(path.relative_to(ROOT))
            record = {
                "collection_id": key,
                "collection": collection["label"],
                "source_file": rel,
                "filename": path.name,
                "sha256": sha256_file(path),
                "bytes": path.stat().st_size,
                "parse_status": parse_status,
                "text": text,
                "token_count": len(tokenize(text)),
                "ingested_at": utc_now(),
                "source_metadata": (
                    "See companion metadata; provenance must be verified."
                ),
            }
            records.append(record)
            count += 1
            audit({
                "action": "ingest",
                "collection": key,
                "file": rel,
                "sha256": record["sha256"],
                "parse_status": parse_status,
            })
        status.append({
            "collection_id": key,
            "collection": collection["label"],
            "directory": str(folder.relative_to(ROOT)),
            "files_found": count,
            "status": "files_ingested" if count else "no_source_files",
        })
    return records, status

def build_comparison(records: list[dict[str, Any]]) -> dict[str, Any]:
    per_collection: dict[str, Counter] = {}
    for key in COLLECTIONS:
        counter: Counter = Counter()
        for record in records:
            if record["collection_id"] == key:
                counter.update(tokenize(record["text"]))
        per_collection[key] = counter

    comparisons = []
    keys = list(COLLECTIONS)
    for i, left_key in enumerate(keys):
        for right_key in keys[i + 1:]:
            left = per_collection[left_key]
            right = per_collection[right_key]
            left_set, right_set = set(left), set(right)
            union = left_set | right_set
            intersection = left_set & right_set
            jaccard = (len(intersection) / len(union)) if union else 0.0
            comparisons.append({
                "left": left_key,
                "right": right_key,
                "shared_distinct_tokens": len(intersection),
                "left_distinct_tokens": len(left_set),
                "right_distinct_tokens": len(right_set),
                "lexical_jaccard": round(jaccard, 6),
                "top_shared_tokens": [
                    {"token": token, "left_count": left[token],
                     "right_count": right[token]}
                    for token in sorted(
                        intersection,
                        key=lambda t: (-(left[t] + right[t]), t)
                    )[:50]
                ],
                "warning": (
                    "Exploratory lexical overlap only. Languages, genres, "
                    "corpus size, translation, and editorial normalization "
                    "strongly affect this measure. It does not establish "
                    "dependence, revision, authorship, or theological intent."
                ),
            })
    return {"method": "Unicode word-token overlap; stopword-filtered",
            "comparisons": comparisons}

def build_document() -> dict[str, Any]:
    records, status = ingest()
    comparison = build_comparison(records)
    all_ready = all(s["files_found"] > 0 for s in status)
    corpus_tokens = sum(r["token_count"] for r in records)

    return {
        "project": {
            "name": "Sinai–Scrolls–Orthodox 2100",
            "version": "1.0.0",
            "generated_at": utc_now(),
            "python": sys.version,
            "scope": (
                "Local source files supplied by the operator; not a claim "
                "to contain every extant manuscript or fragment."
            ),
        },
        "historical_guardrails": [
            "Dead Sea Scrolls predate Codex Sinaiticus.",
            "The Dead Sea Scrolls are not revisions of Codex Sinaiticus.",
            "Codex Sinaiticus is generally dated to the mid-fourth century CE.",
            "Moscow's patriarchate was established in 1589; it did not author "
            "the fourth-century Codex Sinaiticus.",
            "A textual variant is not automatically evidence of corruption.",
            "A future 2100 theological vision is a proposal, not a prophecy.",
        ],
        "collections": [
            {
                "id": key,
                **{k: (str(v) if isinstance(v, Path) else v)
                   for k, v in value.items()},
            }
            for key, value in COLLECTIONS.items()
        ],
        "ingestion_status": status,
        "corpus_completeness": {
            "all_three_collections_have_files": all_ready,
            "files_ingested": len(records),
            "aggregate_token_count": corpus_tokens,
            "claim": (
                "All configured local folders contain at least one supported "
                "file; completeness against the full historical corpus has "
                "NOT been established."
                if all_ready else
                "INCOMPLETE: one or more configured collections contain no "
                "supported source files. No complete-corpus claim is made."
            ),
        },
        "timeline": TIMELINE,
        "textual_comparison": comparison,
        "peace_2100": PEACE_2100,
        "references": HISTORICAL_REFERENCES,
        "source_records": records,
        "integrity": {
            "sha256_per_file": True,
            "original_source_files_modified": False,
            "missing_text_invented": False,
            "manuscripts_merged": False,
            "automatic_theological_conclusions": False,
            "similarity_is_not_proof": True,
        },
    }

def write_outputs(document: dict[str, Any]) -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / "sinai_2100_corpus.json").write_text(
        json.dumps(document, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    with (OUTPUT / "source_inventory.csv").open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        fields = [
            "collection_id", "collection", "source_file", "filename",
            "sha256", "bytes", "parse_status", "token_count",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in document["source_records"]:
            writer.writerow({field: row.get(field) for field in fields})

    lines = [
        "# Sinai–Scrolls–Orthodox 2100",
        "",
        f"Generated: {document['project']['generated_at']}",
        "",
        "## Executive result",
        "",
        document["corpus_completeness"]["claim"],
        "",
        "## Historical guardrails",
        "",
    ]
    lines += [f"- {x}" for x in document["historical_guardrails"]]
    lines += ["", "## Collection ingestion", ""]
    for item in document["ingestion_status"]:
        lines.append(
            f"- **{item['collection']}**: {item['files_found']} files "
            f"({item['status']})"
        )
    lines += ["", "## Chronology", ""]
    for event in TIMELINE:
        lines.append(
            f"- **{event['date']}** — {event['event']} "
            f"({event['classification']})"
        )
    lines += ["", "## Lexical comparison", ""]
    for item in document["textual_comparison"]["comparisons"]:
        lines.append(
            f"- {item['left']} vs {item['right']}: "
            f"{item['shared_distinct_tokens']} shared distinct tokens; "
            f"Jaccard={item['lexical_jaccard']}"
        )
        lines.append(f"  - Caution: {item['warning']}")
    lines += [
        "",
        "## Orthodox Christian vision for 2100",
        "",
        f"**Status:** {PEACE_2100['status']}",
        "",
        PEACE_2100["declaration"],
        "",
        "### Principles",
        "",
    ]
    lines += [f"- {p}" for p in PEACE_2100["principles"]]
    lines += ["", "## Research references", ""]
    for ref in HISTORICAL_REFERENCES:
        lines.append(f"- [{ref['title']}]({ref['url']}) — {ref['supports']}")
    lines += [
        "",
        "## Methodological limitation",
        "",
        "Lexical overlap is only a discovery aid. It does not prove that one "
        "manuscript revises another. Human scholarly review, language-aware "
        "alignment, manuscript images, and verified metadata are required.",
        "",
    ]
    (OUTPUT / "sinai_2100_report.md").write_text(
        "\n".join(lines), encoding="utf-8"
    )
    audit({
        "action": "build_complete",
        "files_ingested": len(document["source_records"]),
        "all_collections_populated":
            document["corpus_completeness"]["all_three_collections_have_files"],
    })

def search_corpus(term: str) -> None:
    document_path = OUTPUT / "sinai_2100_corpus.json"
    if not document_path.exists():
        raise SystemExit("Run 'build' first.")
    document = json.loads(document_path.read_text(encoding="utf-8"))
    needle = term.casefold()
    hits = 0
    for record in document["source_records"]:
        text = record["text"]
        if needle in text.casefold():
            hits += 1
            print(f"\\n[{record['collection']}] {record['source_file']}")
            for match in re.finditer(re.escape(term), text, re.IGNORECASE):
                start, end = max(0, match.start()-100), min(len(text), match.end()+160)
                print("…", re.sub(r"\\s+", " ", text[start:end]), "…")
                break
    print(f"\\nFiles containing {term!r}: {hits}")

def compare_collections(left: str, right: str) -> None:
    document_path = OUTPUT / "sinai_2100_corpus.json"
    if not document_path.exists():
        raise SystemExit("Run 'build' first.")
    document = json.loads(document_path.read_text(encoding="utf-8"))
    left_text = " ".join(
        r["text"] for r in document["source_records"]
        if r["collection_id"] == left
    )
    right_text = " ".join(
        r["text"] for r in document["source_records"]
        if r["collection_id"] == right
    )
    left_tokens, right_tokens = tokenize(left_text), tokenize(right_text)
    matcher = difflib.SequenceMatcher(
        None, left_tokens[:50000], right_tokens[:50000], autojunk=False
    )
    print(f"Token counts: {left}={len(left_tokens)}, "
          f"{right}={len(right_tokens)}")
    print(f"Sequence similarity (first 50,000 tokens): "
          f"{matcher.ratio():.6f}")
    print("WARNING: exploratory statistic only; not evidence of textual "
          "dependence, revision, or corruption.")

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Manuscript provenance, comparison, and Orthodox 2100 "
                    "peace-framework automation."
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="Create source and output directories")
    sub.add_parser("build", help="Ingest sources and build reports")
    p_search = sub.add_parser("search", help="Search ingested corpus")
    p_search.add_argument("term")
    p_compare = sub.add_parser("compare", help="Compare two collections")
    p_compare.add_argument("--left", required=True, choices=COLLECTIONS)
    p_compare.add_argument("--right", required=True, choices=COLLECTIONS)
    args = parser.parse_args()

    if args.command == "init":
        init_project()
    elif args.command == "build":
        doc = build_document()
        write_outputs(doc)
        print(doc["corpus_completeness"]["claim"])
        print(f"Files ingested: {len(doc['source_records'])}")
        print(f"Reports written to: {OUTPUT}")
    elif args.command == "search":
        search_corpus(args.term)
    elif args.command == "compare":
        compare_collections(args.left, args.right)

if __name__ == "__main__":
    main()

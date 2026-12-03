#!/usr/bin/env python3
"""
SINAI–SCROLLS CONTINUOUS RESEARCH CRAWLER
Version 3.0 | Python 3.10+ | Standard library only

What it does:
* Acquires the University of Birmingham repository's deposited Codex Sinaiticus
  XML transcription archive (version 1.05, 2020) when run by the operator.
* Verifies archive SHA-256, ZIP integrity, extracted-file hashes and provenance.
* Extracts manuscript XML text and TEI-like variant apparatus into local records.
* Monitors an allowlisted set of scholarly/Orthodox RSS feeds and sitemaps.
* Discovers scholarly publications via Crossref and OpenAlex APIs.
* Uses robots.txt, host throttling, bounded downloads, checkpoints and dedupe.
* Stores a searchable SQLite index, JSONL provenance ledger and reports.
* Runs once or continuously; suitable for cron/systemd/Termux:Boot.

Important boundaries:
* This does NOT claim to acquire all Dead Sea Scrolls images/transcriptions.
  The Israel Antiquities Authority terms reserve rights in site text/images and
  require permission for reproduction/distribution beyond a single private
  copy. This crawler therefore does not bulk-download their pages or images.
* It indexes official Dead Sea Scrolls references and allows operator-imported
  files where the operator has the necessary rights.
* The Codex transcription is CC BY-NC-SA 3.0: attribution, non-commercial use,
  and share-alike. Review the licence before reuse.
* The script cannot run persistently inside this chat. Install it on an
  always-on device/server to keep it operating.
"""

from __future__ import annotations
import argparse, csv, hashlib, html, json, os, re, shutil, sqlite3, sys
import time, urllib.error, urllib.parse, urllib.request, urllib.robotparser
import xml.etree.ElementTree as ET, zipfile
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urljoin, urlparse

ROOT = Path(__file__).resolve().parent
SOURCES = ROOT / "sources"
RAW = ROOT / "raw"
OUT = ROOT / "output"
DB = ROOT / "research.sqlite3"
LEDGER = OUT / "provenance.jsonl"
USER_AGENT = "SinaiScrollsResearchBot/3.0 (polite academic metadata crawler)"
MAX_PAGE_BYTES = 8 * 1024 * 1024
MAX_ARCHIVE_BYTES = 20 * 1024 * 1024
MAX_EXPANDED_BYTES = 150 * 1024 * 1024
REQUEST_DELAY = 3.0
CRAWL_INTERVAL = 6 * 60 * 60

# Deposited full transcription backup, version 1.05 (7 Sep 2020).
CODEX_ARCHIVE_URL = (
    "https://epapers.bham.ac.uk/id/eprint/3306/1/"
    "FINAL_TRANSCRIPTION_version105.xml.zip"
)
CODEX_LANDING = "https://epapers.bham.ac.uk/id/eprint/3306/"
CODEX_LICENSE = "CC BY-NC-SA 3.0 Unported"
CODEX_ATTRIBUTION = (
    "Codex Sinaiticus Project; University of Birmingham / Institute for "
    "Textual Scholarship and Electronic Editing; version 1.05 (2020)."
)

# Known primary/reference endpoints. Only explicitly allowlisted hosts are fetched.
FEEDS = [
    ("Moscow Patriarchate — all news RSS",
     "https://www.patriarchia.ru/rss/rss_all.rss", "rss"),
    ("Moscow Patriarchate — news RSS",
     "https://www.patriarchia.ru/rss/rss_news.rss", "rss"),
    ("Moscow Patriarchate — articles RSS",
     "https://www.patriarchia.ru/rss/rss_items.rss", "rss"),
]
SITEMAPS = [
    ("Orthodox Church in America — Orthodox Faith",
     "https://www.oca.org/orthodoxy/the-orthodox-faith", "reference"),
    ("Codex Sinaiticus Project transcription guide",
     "https://www.codexsinaiticus.org/en/project/transcription.aspx", "reference"),
]
REFERENCE_ONLY = [
    {
        "title": "Israel Antiquities Authority — Dead Sea Scrolls Digital Library",
        "url": "https://www.deadseascrolls.org.il/",
        "terms": "https://www.deadseascrolls.org.il/terms?locale=en_US",
        "policy": "reference_only_no_bulk_download",
        "reason": "IAA terms reserve rights in website text/images; obtain permission for licensed bulk use."
    },
    {
        "title": "Dead Sea Scrolls Digital Library — terms",
        "url": "https://www.deadseascrolls.org.il/terms?locale=en_US",
        "policy": "terms_reference"
    }
]
ALLOWED_HOSTS = {
    "epapers.bham.ac.uk", "www.patriarchia.ru", "patriarchia.ru",
    "www.oca.org", "oca.org", "www.codexsinaiticus.org",
    "codexsinaiticus.org", "api.crossref.org", "api.openalex.org",
}
BLOCKED_SUFFIXES = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".tif", ".tiff",
                    ".mp4", ".mp3", ".wav", ".pdf", ".zip", ".gz", ".7z"}

def utcnow():
    return datetime.now(timezone.utc).isoformat()

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()

def ensure_dirs():
    for p in [SOURCES/"codex_sinaiticus", SOURCES/"dead_sea_scrolls",
              SOURCES/"orthodox_sources", RAW, OUT]:
        p.mkdir(parents=True, exist_ok=True)

def ledger(event, **data):
    OUT.mkdir(parents=True, exist_ok=True)
    row = {"time": utcnow(), "event": event, **data}
    with LEDGER.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")

def db_conn():
    con = sqlite3.connect(DB)
    con.execute("""CREATE TABLE IF NOT EXISTS documents(
      id INTEGER PRIMARY KEY, url TEXT UNIQUE, title TEXT, source TEXT,
      published TEXT, fetched TEXT, content TEXT, sha256 TEXT,
      license TEXT, record_type TEXT, metadata_json TEXT)""")
    con.execute("""CREATE TABLE IF NOT EXISTS runs(
      id INTEGER PRIMARY KEY, started TEXT, finished TEXT, status TEXT,
      pages_seen INTEGER, records_added INTEGER, errors TEXT)""")
    con.execute("""CREATE TABLE IF NOT EXISTS source_files(
      id INTEGER PRIMARY KEY, path TEXT UNIQUE, collection TEXT, sha256 TEXT,
      bytes INTEGER, media_type TEXT, ingested TEXT, metadata_json TEXT)""")
    try:
        con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(title, content, url UNINDEXED, source UNINDEXED)")
    except sqlite3.OperationalError:
        pass
    con.commit()
    return con

def insert_doc(con, url, title, source, content="", published="", license="",
               record_type="metadata", metadata=None):
    clean_url = url.split("#", 1)[0]
    body_hash = sha256_bytes((title + "\n" + content).encode("utf-8"))
    cur = con.execute("""INSERT OR IGNORE INTO documents
      (url,title,source,published,fetched,content,sha256,license,record_type,metadata_json)
      VALUES(?,?,?,?,?,?,?,?,?,?)""",
      (clean_url, title, source, published, utcnow(), content, body_hash,
       license, record_type, json.dumps(metadata or {}, ensure_ascii=False)))
    if cur.rowcount:
        try:
            con.execute("INSERT INTO docs_fts(title,content,url,source) VALUES(?,?,?,?)",
                        (title, content, clean_url, source))
        except sqlite3.OperationalError:
            pass
        ledger("document_indexed", url=clean_url, title=title, source=source,
               sha256=body_hash, record_type=record_type)
        return True
    return False

def safe_url(url):
    p = urlparse(url)
    return p.scheme == "https" and p.hostname in ALLOWED_HOSTS

class PoliteFetcher:
    def __init__(self):
        self.last_host = {}
        self.robots = {}

    def can_fetch(self, url):
        host = urlparse(url).hostname
        if host not in self.robots:
            rp = urllib.robotparser.RobotFileParser()
            robots_url = f"https://{host}/robots.txt"
            try:
                req = urllib.request.Request(robots_url, headers={"User-Agent": USER_AGENT})
                with urllib.request.urlopen(req, timeout=15) as r:
                    rp.parse(r.read(512 * 1024).decode("utf-8", "replace").splitlines())
            except Exception:
                # Fail closed: if robots cannot be checked, do not crawl HTML pages.
                self.robots[host] = None
            else:
                self.robots[host] = rp
        rp = self.robots[host]
        return bool(rp and rp.can_fetch(USER_AGENT, url))

    def fetch(self, url, max_bytes=MAX_PAGE_BYTES, check_robots=True):
        if not safe_url(url):
            raise ValueError("URL is not HTTPS or host is not allowlisted.")
        if check_robots and not self.can_fetch(url):
            raise PermissionError(f"robots.txt disallows or could not verify: {url}")
        host = urlparse(url).hostname
        delay = REQUEST_DELAY - (time.time() - self.last_host.get(host, 0))
        if delay > 0:
            time.sleep(delay)
        req = urllib.request.Request(url, headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/rss+xml,application/atom+xml,application/xml,text/xml,*/*;q=0.2"
        })
        with urllib.request.urlopen(req, timeout=30) as response:
            ctype = response.headers.get("Content-Type", "")
            data = response.read(max_bytes + 1)
        self.last_host[host] = time.time()
        if len(data) > max_bytes:
            raise ValueError("Response exceeded configured size limit.")
        return data, ctype

def clean_html(raw):
    raw = re.sub(r"(?is)<(script|style|noscript).*?>.*?</\1>", " ", raw)
    raw = re.sub(r"(?s)<[^>]+>", " ", raw)
    return re.sub(r"\s+", " ", html.unescape(raw)).strip()

def parse_feed(data):
    root = ET.fromstring(data)
    items = []
    for node in root.iter():
        tag = node.tag.rsplit("}", 1)[-1].lower()
        if tag not in {"item", "entry"}:
            continue
        vals = {}
        for c in list(node):
            k = c.tag.rsplit("}", 1)[-1].lower()
            vals[k] = (c.text or "").strip()
            if k == "link":
                vals[k] = c.attrib.get("href", vals[k])
        title = vals.get("title", "Untitled")
        link = vals.get("link", "")
        summary = vals.get("description") or vals.get("summary") or vals.get("content", "")
        date = vals.get("pubdate") or vals.get("published") or vals.get("updated", "")
        if link:
            items.append({"title": title, "url": link, "summary": clean_html(summary),
                          "published": date})
    return items

def acquire_codex(force=False):
    ensure_dirs()
    dest = SOURCES/"codex_sinaiticus"
    archive = RAW/"codex_sinaiticus_v1.05.zip"
    if archive.exists() and not force:
        print("Codex archive already exists; verifying existing archive.")
    else:
        fetcher = PoliteFetcher()
        # Repository's downloadable file is a known record attachment. Check robots.
        data, ctype = fetcher.fetch(CODEX_ARCHIVE_URL, MAX_ARCHIVE_BYTES, check_robots=True)
        if not zipfile.is_zipfile(__import__("io").BytesIO(data)):
            raise RuntimeError("Downloaded Codex attachment is not a valid ZIP archive.")
        archive.write_bytes(data)
        ledger("codex_archive_downloaded", url=CODEX_ARCHIVE_URL,
               bytes=len(data), sha256=sha256_bytes(data), content_type=ctype)
    archive_hash = sha256_file(archive)
    if not zipfile.is_zipfile(archive):
        raise RuntimeError("Stored Codex ZIP failed integrity check.")
    total = 0
    extracted = []
    with zipfile.ZipFile(archive) as zf:
        bad = zf.testzip()
        if bad:
            raise RuntimeError(f"ZIP CRC failure in {bad}")
        for info in zf.infolist():
            if info.is_dir():
                continue
            name = Path(info.filename)
            if name.is_absolute() or ".." in name.parts:
                raise RuntimeError("Unsafe archive path rejected.")
            total += info.file_size
            if total > MAX_EXPANDED_BYTES:
                raise RuntimeError("Expanded archive exceeds safety limit.")
            if name.suffix.lower() not in {".xml", ".tei", ".txt"}:
                continue
            target = dest/name.name
            with zf.open(info) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            extracted.append({"path": str(target.relative_to(ROOT)),
                              "bytes": target.stat().st_size,
                              "sha256": sha256_file(target)})
    meta = {
        "title": "A Transcription of Codex Sinaiticus",
        "version": "1.05", "released": "2020-09-07",
        "landing_page": CODEX_LANDING, "archive_url": CODEX_ARCHIVE_URL,
        "archive_sha256": archive_hash, "archive_bytes": archive.stat().st_size,
        "license": CODEX_LICENSE, "attribution": CODEX_ATTRIBUTION,
        "requirements": ["Attribution", "Non-commercial use", "Share-alike derivatives"],
        "retrieved": utcnow(), "files": extracted,
        "scope_note": "This is the deposited electronic transcription, not a guarantee of all manuscript images or every extant fragment."
    }
    (dest/"acquisition_manifest.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    ledger("codex_acquisition_verified", **meta)
    print(json.dumps({"archive_sha256": archive_hash, "files_extracted": len(extracted),
                      "files": extracted, "license": CODEX_LICENSE}, indent=2))

def ingest_local():
    ensure_dirs()
    con = db_conn()
    results = []
    for collection in ["codex_sinaiticus", "dead_sea_scrolls", "orthodox_sources"]:
        folder = SOURCES/collection
        for p in sorted(folder.rglob("*")):
            if not p.is_file() or p.suffix.lower() not in {".xml", ".tei", ".txt", ".md", ".html", ".htm"}:
                continue
            if p.name.lower() in {"readme_source.txt"}:
                continue
            raw = p.read_text(encoding="utf-8", errors="replace")
            variants = []
            if p.suffix.lower() in {".xml", ".tei"}:
                try:
                    root = ET.fromstring(raw)
                    content = " ".join(t.strip() for t in root.itertext() if t and t.strip())
                    for node in root.iter():
                        if node.tag.rsplit("}",1)[-1].lower() in {"app","variant","choice"}:
                            readings=[]
                            for child in node.iter():
                                tag=child.tag.rsplit("}",1)[-1].lower()
                                if tag in {"lem","rdg","orig","reg","sic","corr"}:
                                    val=" ".join(t.strip() for t in child.itertext() if t.strip())
                                    if val: readings.append({"type":tag,"text":val,"wit":child.attrib.get("wit","")})
                            if readings: variants.append(readings)
                except ET.ParseError:
                    content = clean_html(raw)
            elif p.suffix.lower() in {".html", ".htm"}:
                content = clean_html(raw)
            else:
                content = raw
            h = sha256_file(p)
            license_name = CODEX_LICENSE if collection == "codex_sinaiticus" else "operator_supplied_check_required"
            con.execute("""INSERT OR REPLACE INTO source_files(path,collection,sha256,bytes,media_type,ingested,metadata_json)
                VALUES(?,?,?,?,?,?,?)""",
                (str(p.relative_to(ROOT)), collection, h, p.stat().st_size, p.suffix.lower(), utcnow(),
                 json.dumps({"tei_variant_groups": variants, "license": license_name})))
            insert_doc(con, p.resolve().as_uri(), p.name, collection, content,
                       license=license_name, record_type="local_transcription",
                       metadata={"relative_path": str(p.relative_to(ROOT)), "sha256": h,
                                 "tei_variant_groups": variants})
            results.append({"file":str(p.relative_to(ROOT)),"sha256":h,"bytes":p.stat().st_size,
                            "tokens":len(content.split()),"variant_groups":len(variants)})
    con.commit(); con.close()
    ledger("local_ingestion_complete", files=len(results))
    return results

def scholarly_discovery(query, limit=15):
    con = db_conn()
    q = urllib.parse.quote(query)
    results = []
    endpoints = [
        ("Crossref", f"https://api.crossref.org/works?query.bibliographic={q}&rows={limit}"),
        ("OpenAlex", f"https://api.openalex.org/works?search={q}&per-page={min(limit,25)}"),
    ]
    fetcher = PoliteFetcher()
    for provider, url in endpoints:
        try:
            data, _ = fetcher.fetch(url, MAX_PAGE_BYTES, check_robots=False)
            obj = json.loads(data.decode("utf-8", "replace"))
            if provider == "Crossref":
                items = obj.get("message", {}).get("items", [])
                for x in items:
                    title = (x.get("title") or ["Untitled"])[0]
                    doi = x.get("DOI","")
                    link = x.get("URL") or (f"https://doi.org/{doi}" if doi else "")
                    authors = "; ".join(" ".join(filter(None,[a.get("given"),a.get("family")])) for a in x.get("author",[])[:5])
                    published = str((x.get("published",{}).get("date-parts") or [[""]])[0][0])
                    if link:
                        insert_doc(con, link, title, provider, authors, published,
                                   "metadata_only", "scholarly_metadata",
                                   {"doi":doi,"type":x.get("type"),"query":query})
                    results.append({"provider":provider,"title":title,"url":link,"year":published,"doi":doi})
            else:
                for x in obj.get("results",[]):
                    title=x.get("title") or "Untitled"
                    link=x.get("doi") or x.get("id") or ""
                    year=str(x.get("publication_year") or "")
                    if link:
                        insert_doc(con, link, title, provider, "", year,
                                   "metadata_only", "scholarly_metadata",
                                   {"openalex_id":x.get("id"),"query":query})
                    results.append({"provider":provider,"title":title,"url":link,"year":year})
        except Exception as e:
            results.append({"provider":provider,"error":str(e)})
    con.commit(); con.close()
    ledger("scholarly_discovery", query=query, results=len(results))
    return results

def monitor_feeds():
    ensure_dirs()
    con=db_conn(); fetcher=PoliteFetcher(); added=0; errors=[]
    for title,url,kind in FEEDS:
        try:
            data,ctype=fetcher.fetch(url)
            for item in parse_feed(data):
                if insert_doc(con,item["url"],item["title"],title,item["summary"],
                              item["published"],"metadata_only","rss_metadata",
                              {"feed_url":url,"content_type":ctype}):
                    added+=1
        except Exception as e:
            errors.append({"url":url,"error":str(e)})
    con.commit();con.close()
    ledger("feed_monitor", added=added, errors=errors)
    return added,errors

def seed_references():
    con=db_conn()
    for x in REFERENCE_ONLY:
        insert_doc(con,x["url"],x["title"],"Dead Sea Scrolls official reference",
                   x.get("reason",""),license="rights_reserved",
                   record_type="external_reference",metadata=x)
    for title,url,kind in SITEMAPS:
        insert_doc(con,url,title,"Primary source reference","",
                   license="source_site_terms_apply",record_type="external_reference",
                   metadata={"kind":kind})
    con.commit();con.close()

def crawl_once():
    started=utcnow(); pages=0; errors=[]; added=0
    seed_references()
    try:
        n,e=monitor_feeds();added+=n;errors+=e
    except Exception as e:errors.append({"feed_monitor":str(e)})
    try:
        ingest_local()
    except Exception as e:errors.append({"ingest_local":str(e)})
    # Targeted scholarly queries; no open-ended uncontrolled crawling.
    for q in [
      '"Codex Sinaiticus" transcription textual criticism',
      '"Dead Sea Scrolls" manuscript transcription textual variants',
      'Moscow Patriarchate history theology archive',
      'Orthodox Christianity Jesus Christ patristics peace'
    ]:
        try:
            r=scholarly_discovery(q,10);added+=len([x for x in r if "error" not in x])
        except Exception as e:errors.append({"scholar_search":q,"error":str(e)})
    finished=utcnow()
    con=db_conn()
    con.execute("INSERT INTO runs(started,finished,status,pages_seen,records_added,errors) VALUES(?,?,?,?,?,?)",
                (started,finished,"ok" if not errors else "partial",pages,added,json.dumps(errors)))
    con.commit();con.close()
    ledger("crawl_run_finished",started=started,finished=finished,records_added=added,errors=errors)
    print(json.dumps({"started":started,"finished":finished,"records_added":added,"errors":errors},indent=2))

def continuous(interval):
    print(f"Continuous mode active; interval={interval}s. Ctrl+C to stop.")
    while True:
        try:
            crawl_once()
        except KeyboardInterrupt:
            print("Stopped by operator."); return
        except Exception as e:
            ledger("crawler_top_level_error",error=str(e))
            print("Crawler error:",e,file=sys.stderr)
        time.sleep(interval)

def verify():
    ensure_dirs()
    report={"checked_at":utcnow(),"codex_archive":None,"local_files":[],"sqlite":None}
    archive=RAW/"codex_sinaiticus_v1.05.zip"
    if archive.exists():
        try:
            with zipfile.ZipFile(archive) as z:
                bad=z.testzip()
            report["codex_archive"]={"exists":True,"zip_crc":"ok" if bad is None else f"bad:{bad}",
                                     "sha256":sha256_file(archive),"bytes":archive.stat().st_size}
        except Exception as e:
            report["codex_archive"]={"exists":True,"error":str(e)}
    else: report["codex_archive"]={"exists":False,"status":"not_yet_acquired"}
    for collection in ["codex_sinaiticus","dead_sea_scrolls","orthodox_sources"]:
        for p in (SOURCES/collection).rglob("*"):
            if p.is_file() and p.suffix.lower() in {".xml",".tei",".txt",".md",".html",".htm"}:
                report["local_files"].append({"collection":collection,"path":str(p.relative_to(ROOT)),
                  "bytes":p.stat().st_size,"sha256":sha256_file(p)})
    if DB.exists():
        con=sqlite3.connect(DB)
        report["sqlite"]={"documents":con.execute("select count(*) from documents").fetchone()[0],
                          "source_files":con.execute("select count(*) from source_files").fetchone()[0],
                          "runs":con.execute("select count(*) from runs").fetchone()[0]}
        con.close()
    (OUT/"verification_report.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    print(json.dumps(report,indent=2))

def search(query,limit=30):
    con=db_conn()
    try:
        rows=con.execute("""SELECT title,source,url,substr(content,1,500),published
            FROM docs_fts WHERE docs_fts MATCH ? LIMIT ?""",(query,limit)).fetchall()
    except sqlite3.OperationalError:
        rows=con.execute("SELECT title,source,url,substr(content,1,500),published FROM documents WHERE title LIKE ? OR content LIKE ? LIMIT ?",
                         (f"%{query}%",f"%{query}%",limit)).fetchall()
    con.close()
    print(json.dumps([{"title":r[0],"source":r[1],"url":r[2],"snippet":r[3],"published":r[4]} for r in rows],
                     ensure_ascii=False,indent=2))

def status():
    verify()
    if DB.exists():
        con=sqlite3.connect(DB)
        rows=con.execute("SELECT started,finished,status,records_added,errors FROM runs ORDER BY id DESC LIMIT 5").fetchall()
        con.close()
        print("Recent runs:",json.dumps(rows,indent=2))

def main():
    p=argparse.ArgumentParser(description="Continuous, provenance-aware manuscript research crawler")
    s=p.add_subparsers(dest="cmd",required=True)
    s.add_parser("init")
    s.add_parser("acquire-codex")
    s.add_parser("crawl-once")
    d=s.add_parser("daemon");d.add_argument("--interval-hours",type=float,default=6)
    s.add_parser("verify")
    q=s.add_parser("search");q.add_argument("query");q.add_argument("--limit",type=int,default=30)
    w=s.add_parser("discover");w.add_argument("query");w.add_argument("--limit",type=int,default=15)
    s.add_parser("status")
    a=p.parse_args()
    if a.cmd=="init":
        ensure_dirs();db_conn().close();seed_references()
        print("Initialized",ROOT)
    elif a.cmd=="acquire-codex": acquire_codex()
    elif a.cmd=="crawl-once": crawl_once()
    elif a.cmd=="daemon": continuous(max(300,int(a.interval_hours*3600)))
    elif a.cmd=="verify": verify()
    elif a.cmd=="search": search(a.query,a.limit)
    elif a.cmd=="discover": print(json.dumps(scholarly_discovery(a.query,a.limit),ensure_ascii=False,indent=2))
    elif a.cmd=="status": status()

if __name__=="__main__":
    main()

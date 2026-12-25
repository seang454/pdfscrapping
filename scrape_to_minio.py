"""
Collects public PDFs about farming, weather, floods and the coast of Cambodia and saves them in MinIO,
where the Spring Boot backend finds them and prepares them for the AI.

    python scrape_to_minio.py --dry-run     only search, write report.csv, save nothing
    python scrape_to_minio.py               search, download and save

A PDF is saved only when it is about Cambodia and our topics, is not in the library yet, may be used, is small enough
for the backend and has text that can be read. Every decision is written to report.csv.
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import re
import sys
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv()

HERE = Path(__file__).parent
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "weather-knowledge")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

MAX_NEW_PDFS = int(os.getenv("MAX_NEW_PDFS", "500"))
MAX_PER_QUERY = int(os.getenv("MAX_PER_QUERY", "200"))
WORKERS = int(os.getenv("WORKERS", "4"))
TIMEOUT = int(os.getenv("REQUEST_TIMEOUT_SEC", "30"))
HOST_DELAY = float(os.getenv("HOST_DELAY_SEC", "1.0"))  # between two requests to the same website
MAX_PDF_BYTES = 25 * 1024 * 1024  # KnowledgeIngestionService.MAX_PDF_BYTES in the backend
MAX_DOWNLOAD_SEC = 120
# Without a key OpenAlex allows about 100 searches a day for everybody on the same internet connection. A key is free.
OPENALEX_KEY = os.getenv("OPENALEX_API_KEY", "")
CATALOGUE_KEY = "_catalogue.json"  # not a .pdf, so the backend ignores it

CKAN = {
    "odc": "https://data.opendevelopmentcambodia.net/api/3/action/package_search",
    "odm": "https://data.opendevelopmentmekong.net/api/3/action/package_search",
}

# ------------------------------------------------------------------ what we want

CAMBODIA = re.compile(r"cambod|khmer|kampuchea|tonle sap|phnom penh|battambang|siem reap|kampot|កម្ពុជា|ខ្មែរ|ទន្លេសាប", re.I)
OTHER_COUNTRY = re.compile(
    r"viet\s?nam|việt|\blaos?\b|lao pdr|thailand|thai\b|myanmar|burma|china|yunnan|indonesia|philippin|bangladesh|nepal|india\b|africa|zambia|ethiopia|kenya", re.I)
TOPIC = re.compile(
    r"agri|farm|crop|rice|paddy|cassava|pepper|maize|corn\b|cashew|mango|rubber|vegetable|horticult|fruit|soil|fertili[sz]|irrigat|water|seed|pest|"
    r"disease|livestock|cattle|poultry|fish|aquacultur|flood|drought|climat|weather|rainfall|monsoon|storm|coast|marine|mangrove|sea level|forest|"
    r"food|nutrition|dengue|heat|air (quality|pollution)|disaster|mekong|"
    r"កសិ|ដំណាំ|ស្រូវ|អង្ករ|ម្រេច|ពោត|ដំឡូង|ស្វាយ|បន្លែ|ផ្លែឈើ|ដីស|ជីជាតិ|ស្រោចស្រព|ធារាសាស្ត្រ|ទឹក|ពូជ|សត្វ|ជំងឺ|នេសាទ|ត្រី|ជំនន់|រាំងស្ងួត|អាកាសធាតុ|ភ្លៀង|ឆ្នេរ|សមុទ្រ|ព្រៃ|ស្បៀង|គ្រោះ", re.I)
# Papers of projects, companies and offices. They are about farming only by name and push useful pages out of the AI's results.
OFFICE = re.compile(
    r"procurement|audit(or|ed)?\b|financ\w* (statement|management|report)|terms of reference|\btor\b|tender|bidding|invoice|restructuring paper|"
    r"implementation (status|completion)|\bisr\b|safeguards?\b|\besrs\b|\bescp\b|commitment plan|stakeholder engagement|social review summary|"
    r"project information document|resettlement|loan agreement|grant agreement|environmental (impact )?assessment|\beia\b|"
    r"land concession|concession(aire)?s? profile|company profile|\bco\.?,? ltd|press release|minutes of|curriculum vitae|"
    r"^letter|sub-?decree|royal decree|\bprakas\b|\blaw on\b|\bcircular\b|"
    r"communit(y|ies) (forest|fisher)\w* (agreement|area|management plan|information)|"
    r"សម្បទាន|លទ្ធកម្ម|សវនកម្ម|ដេញថ្លៃ|ក្រុមហ៊ុន|លិខិត|អនុក្រឹត្យ|ក្រឹត្យ|ប្រកាស|សេចក្[តដ]ីសម្រេច|សារាចរ|ច្បាប់|សន្យា|អនុក្រឹ|សេចក្[តដ]ីណែនាំ|ពន្ធដារ|ថ្លៃឈ្នួល|ភារកិច្ច|"
    r"វាយតម្លៃហេតុប៉ះពាល់|គ្រប់គ្រងបរិស្ថាន|ប្[តដ]េជ្ញាចិត្ត|ភាគីពាក់ព័ន្ធ|ជនជាតិដើមភាគតិច|យេនឌ័រ|ព្រៃ\S*សហគមន៍|សហគមន៍ព្រៃ|"
    r"កិច្ចព្រមព្រៀង|សហគមន៍\s*(នេសាទ|ព្រៃឈើ)|នេសាទ\s*សហគមន៍|ផ្ទាំងព័ត៌មាន", re.I)
# Medical research that no user of a weather and farming app asks about.
MEDICAL = re.compile(r"plasmodium|falciparum|vivax|malaria|artemisinin|helminth|\bhiv\b|tubercul|hepatitis|genom|genotyp|patients?\b|serolog|clinical", re.I)
CROPS = [  # folder names that the backend knows
    ("RICE_DRY", re.compile(r"dry[- ]season rice|ស្រូវប្រាំង", re.I)),
    ("RICE_WET", re.compile(r"\brice\b|paddy|ស្រូវ", re.I)),
    ("CASSAVA", re.compile(r"cassava|ដំឡូងមី", re.I)),
    ("PEPPER", re.compile(r"(black|kampot) pepper|piper nigrum|ម្រេច", re.I)),
    ("CORN", re.compile(r"maize|\bcorn\b|ពោត", re.I)),
    ("VEGETABLES", re.compile(r"vegetable|horticultur|បន្លែ", re.I)),
]


@dataclass
class Found:
    source: str
    title: str
    url: str
    category: str
    licence: str = ""
    language: str = ""
    year: str = ""
    # True when the catalogue itself guarantees that the document is about Cambodia.
    about_cambodia: bool = False

    def __post_init__(self) -> None:
        # Khmer titles often hold invisible spaces inside words, which hide the words from every rule below.
        self.title = re.sub(r"\s+", " ", re.sub(r"[\u200b-\u200d\u2060\ufeff]", "", unicodedata.normalize("NFC", self.title or ""))).strip()


def licence_state(licence: str) -> str:
    """'no' when the licence forbids commercial use: the website sells plans."""
    text = re.sub(r"[\s_-]+", " ", (licence or "").lower())
    if re.search(r"\bnc\b|non ?commercial", text):
        return "no"
    return "yes" if re.search(r"\bcc ?by|cc ?0|public domain|creative commons attribution|open data commons", text) else "not stated"


def reason_to_skip(f: Found) -> str | None:
    if not f.title or not f.url.lower().startswith(("http://", "https://")):
        return "no title or link"
    if f.language and f.language not in ("en", "km"):
        return f"language {f.language}"
    if OFFICE.search(f.title):
        return "office or company paper"
    if MEDICAL.search(f.title) and not re.search(r"dengue|heat|climat", f.title, re.I):
        return "medical research"
    if not TOPIC.search(f.title):
        return "other topic"
    if not CAMBODIA.search(f.title) and (OTHER_COUNTRY.search(f.title) or not f.about_cambodia):
        return "not about Cambodia"
    state = licence_state(f.licence)
    if state == "no":
        return "licence forbids commercial use"
    # Research papers belong to their authors. Reports of ministries and banks are kept, and the catalogue notes the gap.
    if state == "not stated" and f.source in ("openalex", "europepmc"):
        return "licence not stated"
    return None


# ------------------------------------------------------------------ names

def clean_name(title: str, limit: int = 200) -> str:
    """Keeps Khmer letters. Removing them turned every Khmer title into the same empty name.

    The limit is in bytes: MinIO allows 255 for one name, and a Khmer letter takes three."""
    name = re.sub(r"\.pdf$", "", title.strip(), flags=re.I)
    name = re.sub(r"[^a-zA-Z0-9\u1780-\u17d3\u17dc\u17dd\u17e0-\u17e9._-]+", "_", name).strip("._-")
    name = name.encode()[:limit].decode(errors="ignore")
    # A name must not end with half a Khmer letter (the sign that joins two consonants).
    return name.rstrip("._-\u17d2")


def title_key(title: str) -> str:
    """The same for one paper in two catalogues, however they write its title."""
    return re.sub(r"[^a-z0-9\u1780-\u17d3]+", "", unicodedata.normalize("NFKD", title).lower())[:80]


def folder_of(f: Found) -> str:
    if f.category != "agriculture":
        return f.category
    crop = next((code for code, words in CROPS if words.search(f.title)), None)
    return f"agriculture/{crop}" if crop else "agriculture"


def object_key(f: Found, taken: dict[str, str]) -> str:
    """Two different PDFs with the same title get two names. `taken` maps a name to the link it came from."""
    name = clean_name(f.title) or "document"
    key = f"{folder_of(f)}/{f.source}_{name}.pdf"
    if taken.get(key, f.url) != f.url:
        key = f"{folder_of(f)}/{f.source}_{name}_{hashlib.sha256(f.url.encode()).hexdigest()[:6]}.pdf"
    return key


# ------------------------------------------------------------------ polite requests

class Busy(requests.RequestException):
    """The website asked us to stop for now. Its other PDFs wait for the next run."""


class Web:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "CambodiaFarmLibrary/2.0"
        # Some websites answer "come back in an hour". Waiting for them would hold up all the others, see `busy`.
        retry = Retry(total=2, connect=1, read=0, backoff_factor=2, status_forcelist=(500, 502, 503, 504), respect_retry_after_header=False)
        self.session.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=WORKERS * 2))
        self.session.mount("http://", HTTPAdapter(max_retries=retry, pool_maxsize=WORKERS * 2))
        self._next: dict[str, float] = {}
        self.busy: set[str] = set()
        self._lock = threading.Lock()

    def get(self, url: str, **kwargs) -> requests.Response:
        host = urlparse(url).netloc
        if host in self.busy:
            raise Busy(host)
        with self._lock:
            start = max(time.monotonic(), self._next.get(host, 0.0))
            self._next[host] = start + HOST_DELAY
        time.sleep(max(0.0, start - time.monotonic()))
        answer = self.session.get(url, timeout=TIMEOUT, **kwargs)
        if answer.status_code == 429:
            answer.close()
            self.busy.add(host)
            raise Busy(host)
        answer.raise_for_status()
        return answer


# ------------------------------------------------------------------ catalogues

def find_openalex(web: Web, query: str, category: str) -> list[Found]:
    found, page = [], 1
    while len(found) < MAX_PER_QUERY and page <= 5:
        works = web.get("https://api.openalex.org/works", params={
            # Cambodia must be in the title or the summary. A plain search also returns papers that only cite one about Cambodia.
            "filter": f"open_access.is_oa:true,language:en|km,title_and_abstract.search:cambodia ({query})",
            "select": "title,publication_year,language,best_oa_location", "per-page": 100, "page": page},
            headers={"Authorization": f"Bearer {OPENALEX_KEY}"} if OPENALEX_KEY else {}).json().get("results", [])
        for w in works:
            place = w.get("best_oa_location") or {}
            if place.get("pdf_url"):
                found.append(Found("openalex", w.get("title") or "", place["pdf_url"], category, place.get("license") or "",
                                   w.get("language") or "", str(w.get("publication_year") or ""), True))
        if len(works) < 100:
            break
        page += 1
    return found


def find_europepmc(web: Web, query: str, category: str) -> list[Found]:
    found, cursor = [], "*"
    for _ in range(5):
        data = web.get("https://www.ebi.ac.uk/europepmc/webservices/rest/search", params={
            "query": f"(TITLE:Cambodia OR ABSTRACT:Cambodia) AND ({query}) AND OPEN_ACCESS:y AND HAS_PDF:y",
            "format": "json", "resultType": "core", "pageSize": 100, "cursorMark": cursor}).json()
        for item in data.get("resultList", {}).get("result", []):
            if item.get("pmcid"):
                found.append(Found("europepmc", re.sub(r"<[^>]+>", "", item.get("title") or ""), f"https://europepmc.org/articles/{item['pmcid']}?pdf=render",
                                   category, item.get("license") or "", "en" if item.get("language", "eng") == "eng" else item["language"],
                                   str(item.get("pubYear") or ""), True))
        following = data.get("nextCursorMark")
        if len(found) >= MAX_PER_QUERY or not following or following == cursor:
            break
        cursor = following
    return found


def find_worldbank(web: Web, query: str, category: str) -> list[Found]:
    found = []
    for start in range(0, MAX_PER_QUERY, 50):
        documents = web.get("https://search.worldbank.org/api/v2/wds", params={
            "format": "json", "qterm": query, "count_exact": "Cambodia", "rows": 50, "os": start,
            "fl": "display_title,pdfurl,docdt,lang"}).json().get("documents", {})
        rows = [d for d in documents.values() if isinstance(d, dict) and d.get("pdfurl")]
        for d in rows:
            title = re.sub(r"\s+", " ", d.get("display_title") or "")
            found.append(Found("worldbank", title, d["pdfurl"].replace("http://", "https://", 1), category, "",
                               "en" if "English" in (d.get("lang") or "English") else "km" if d["lang"] in ("Cambodian", "Khmer") else d["lang"], str(d.get("docdt") or "")[:4], True))
        if not rows:
            break
    return found


def find_ckan(web: Web, portal: str, query: str, category: str) -> list[Found]:
    found = []
    for start in range(0, 400, 100):
        packages = web.get(CKAN[portal], params={"q": query, "rows": 100, "start": start}).json().get("result", {}).get("results", [])
        for p in packages:
            titles = p.get("title_translated") if isinstance(p.get("title_translated"), dict) else {}
            for r in p.get("resources", []):
                url = r.get("url") or ""
                if (r.get("format") or "").upper() != "PDF" and not url.lower().endswith(".pdf"):
                    continue
                languages = r.get("odm_language") or p.get("odm_language") or []
                languages = [languages] if isinstance(languages, str) else languages
                languages = " ".join(languages).lower().replace("cambodian", "km").replace("khmer", "km").replace("english", "en")
                codes = re.findall(r"[a-z]+", languages)
                language = next((x for x in ("km", "en") if x in codes), codes[0] if codes else "")
                own = (r.get("name") or "").strip()
                main = titles.get(language) or p.get("title") or ""
                # "Khmer" or "Part 1" says nothing without the title of the document.
                title = own if len(own) >= 25 or not main else (f"{main} - {own}" if own and own.lower() not in main.lower() else main)
                found.append(Found(portal, title, url, category, p.get("license_title") or "", language,
                                   (re.search(r"(19|20)\d\d", str(p.get("odm_date_uploaded") or p.get("marc21_260c") or "")) or [""])[0], portal == "odc"))
        if len(packages) < 100 or len(found) >= MAX_PER_QUERY * 2:
            break
    return found


FINDERS = {
    "openalex": find_openalex,
    "europepmc": find_europepmc,
    "worldbank": find_worldbank,
    "odc": lambda web, q, c: find_ckan(web, "odc", q, c),
    "odm": lambda web, q, c: find_ckan(web, "odm", q, c),
}


def search_all(web: Web, sources: dict) -> list[Found]:
    jobs = [(name, item) for name, items in sources.items() for item in items]

    def run(job):
        name, item = job
        try:
            result = FINDERS[name](web, item["query"], item["category"])
            print(f"[SEARCH] {name}: '{item['query']}' -> {len(result)}")
            return result
        except Busy:
            print(f"[BUSY] {name}: '{item['query']}' left out, this website allows no more searches for now. Try again tomorrow.")
            return []
        except (requests.RequestException, ValueError) as error:
            print(f"[WARN] {name}: '{item['query']}' failed ({type(error).__name__})")
            return []

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        return [f for result in pool.map(run, jobs) for f in result]


# ------------------------------------------------------------------ the library in MinIO

class Library:
    """What is already saved. The catalogue keeps the link and licence that a file name cannot hold."""

    def __init__(self, client=None) -> None:
        self.client = client
        self.files: dict[str, dict] = {}
        self.refused: dict[str, str] = {}
        self.md5: set[str] = set()
        self.titles: dict[str, str] = {}
        self.lock = threading.Lock()
        if client is None:
            return
        keys = set()
        for item in client.list_objects(MINIO_BUCKET, recursive=True):
            if item.object_name.lower().endswith(".pdf"):
                keys.add(item.object_name)
                self.md5.add((item.etag or "").strip('"'))
                source, _, rest = Path(item.object_name).stem.partition("_")
                self.titles.setdefault(title_key(rest), source)
        if any(True for _ in client.list_objects(MINIO_BUCKET, prefix=CATALOGUE_KEY)):
            answer = client.get_object(MINIO_BUCKET, CATALOGUE_KEY)
            try:
                saved = json.loads(answer.read())
            finally:
                answer.close()
                answer.release_conn()
            # A PDF that was deleted on the admin page must not count as saved, and must not come back.
            self.files = {k: v for k, v in saved.get("files", {}).items() if k in keys}
            self.refused = saved.get("refused", {}) | {v["url"]: "deleted from the library" for k, v in saved.get("files", {}).items() if k not in keys}
        # Older files have no entry. An unknown link keeps a new PDF from replacing one of them.
        self.taken = {k: self.files.get(k, {}).get("url", "unknown") for k in keys}

    taken: dict[str, str] = {}

    def save_catalogue(self) -> None:
        with self.lock:
            data = json.dumps({"files": self.files, "refused": self.refused}, ensure_ascii=False, indent=1).encode()
        self.client.put_object(MINIO_BUCKET, CATALOGUE_KEY, io.BytesIO(data), len(data), content_type="application/json")


def choose(found: list[Found], library: Library) -> list[tuple[Found, str]]:
    """Every find with 'new' or the reason why it is left out."""
    links = {v["url"] for v in library.files.values()}
    titles = dict(library.titles)
    decisions = []
    for f in found:
        key = title_key(f.title)
        reason = reason_to_skip(f)
        if reason is None:
            if f.url in links:
                reason = "already saved" if any(v["url"] == f.url for v in library.files.values()) else "found twice"
            elif f.url in library.refused:
                reason = library.refused[f.url]
            # One paper is often in both research catalogues. Two reports of one portal can share a title and still differ.
            elif key and key in titles and (titles[key] != f.source or f.source in ("openalex", "europepmc")):
                reason = "same title already saved"
        if reason is None:
            links.add(f.url)
            titles.setdefault(key, f.source)
        decisions.append((f, reason or "new"))
    return decisions


# ------------------------------------------------------------------ download

class Refused(Exception):
    """This PDF will never fit, so it is not tried again."""


def download(web: Web, url: str) -> bytes:
    end = time.monotonic() + MAX_DOWNLOAD_SEC
    with web.get(url, stream=True) as answer:
        if int(answer.headers.get("Content-Length") or 0) > MAX_PDF_BYTES:
            raise Refused("larger than 25 MB")
        data = bytearray()
        for chunk in answer.iter_content(131072):
            data += chunk
            if time.monotonic() > end:
                raise TimeoutError
            if len(data) > MAX_PDF_BYTES:
                raise Refused("larger than 25 MB")
    if not data.startswith(b"%PDF-"):
        raise Refused("not a PDF file")
    return bytes(data)


def check_text(data: bytes, khmer_expected: bool) -> None:
    """A scan without text cannot be searched, and the backend would try it again every 15 minutes."""
    from pypdf import PdfReader
    logging.getLogger("pypdf").setLevel(logging.CRITICAL)  # it reports every small fault in a file
    try:
        reader = PdfReader(io.BytesIO(data))
        pages = reader.pages[:8]
        text = " ".join(p.extract_text() or "" for p in pages)
    except Exception as error:  # pypdf raises many kinds of errors for damaged files
        raise Refused(f"cannot be opened ({type(error).__name__})") from error
    khmer = len(re.findall(r"[\u1780-\u17ff]", text))
    letters = khmer + len(re.findall(r"[A-Za-z]", text))
    if letters < 300:
        raise Refused("no text, probably a scan")
    if khmer_expected and khmer < 200:
        raise Refused("old Khmer font, the text is not readable")


def save(web: Web, library: Library, f: Found) -> str:
    data = download(web, f.url)
    digest = hashlib.md5(data, usedforsecurity=False).hexdigest()
    with library.lock:
        if digest in library.md5:
            raise Refused("same file already saved")
    check_text(data, f.language == "km" or bool(re.search(r"[\u1780-\u17ff]", f.title)))
    with library.lock:
        if digest in library.md5:
            raise Refused("same file already saved")
        library.md5.add(digest)
        key = object_key(f, library.taken)
        library.taken[key] = f.url
    try:
        # One part, so that the ETag is the MD5 of the file and copies are found next time.
        library.client.put_object(MINIO_BUCKET, key, io.BytesIO(data), len(data), content_type="application/pdf", part_size=MAX_PDF_BYTES)
    except Exception:
        with library.lock:
            library.md5.discard(digest)
            library.taken.pop(key, None)
        raise
    with library.lock:
        library.files[key] = {"title": f.title, "url": f.url, "source": f.source, "licence": f.licence or "not stated",
                              "language": f.language, "year": f.year, "bytes": len(data), "saved": time.strftime("%Y-%m-%d")}
    return key


def write_report(decisions: list[tuple[Found, str]]) -> None:
    with open(HERE / "report.csv", "w", newline="", encoding="utf-8-sig") as file:
        out = csv.writer(file)
        out.writerow(["decision", "source", "language", "year", "licence", "folder", "title", "link"])
        for f, decision in sorted(decisions, key=lambda d: (d[1] not in ("new", "saved"), d[1])):
            out.writerow([decision, f.source, f.language, f.year, f.licence or "not stated", folder_of(f), f.title, f.url])


def connect():
    from minio import Minio
    local = MINIO_ENDPOINT.split(":")[0] in ("localhost", "127.0.0.1")
    user = os.getenv("MINIO_ACCESS_KEY") or ("minioadmin" if local else None)
    password = os.getenv("MINIO_SECRET_KEY") or ("minioadmin123" if local else None)
    if not user or not password:
        raise SystemExit("Set MINIO_ACCESS_KEY and MINIO_SECRET_KEY in the file .env (see .env.example).")
    client = Minio(MINIO_ENDPOINT, access_key=user, secret_key=password, secure=MINIO_SECURE)
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
    return client


def main() -> None:
    options = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    options.add_argument("--dry-run", action="store_true", help="search only, save nothing, do not use MinIO")
    options.add_argument("--max-new", type=int, default=MAX_NEW_PDFS, help="stop after this many new PDFs")
    args = options.parse_args()
    # The Windows console may use an alphabet without Khmer and would stop the program at the first Khmer title.
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)

    library = Library(None if args.dry_run else connect())
    print(f"[LIBRARY] {len(library.taken)} PDFs saved so far" if not args.dry_run else "[DRY RUN] nothing will be saved")
    web = Web()
    sources = json.loads((HERE / "sources.json").read_text(encoding="utf-8"))
    decisions = choose(search_all(web, sources), library)

    if not args.dry_run:
        results: dict[int, str] = {}
        done = {"saved": 0}
        stop = threading.Event()

        def work(index: int) -> None:
            f = decisions[index][0]
            if stop.is_set():
                results[index] = "next run"
                return
            try:
                key = save(web, library, f)
                results[index] = "saved"
                with library.lock:
                    done["saved"] += 1
                    count = done["saved"]
                print(f"[{count}/{args.max_new}] {key}")
                if count >= args.max_new:
                    stop.set()
                if count % 25 == 0:
                    library.save_catalogue()
            except Busy:
                results[index] = "next run (website busy)"
            except Refused as why:
                results[index] = str(why)
                with library.lock:
                    library.refused[f.url] = str(why)
            except Exception as error:  # one bad website must not stop the others; it is tried again next time
                results[index] = f"failed ({type(error).__name__})"

        try:
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                list(pool.map(work, [i for i, (_, d) in enumerate(decisions) if d == "new"]))
        finally:
            library.save_catalogue()
            decisions = [(f, results.get(i, d)) for i, (f, d) in enumerate(decisions)]
            write_report(decisions)
    else:
        write_report(decisions)

    counts: dict[str, int] = {}
    for _, decision in decisions:
        counts[decision] = counts.get(decision, 0) + 1
    print("\nResult (all details are in report.csv):")
    for decision, count in sorted(counts.items(), key=lambda c: -c[1]):
        print(f"  {count:5}  {decision}")


if __name__ == "__main__":
    main()

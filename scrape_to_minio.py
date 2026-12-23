"""
Cambodia Weather & Agriculture PDF Scraper -> MinIO Uploader

Collects public Cambodia agriculture, rice, climate, flood, and marine PDFs from:
  1. World Bank Documents & Reports API (search.worldbank.org/api/v2/wds)
  2. UN OCHA Humanitarian Data Exchange / HDX (data.humdata.org)
  3. Open Development Cambodia / ODC (data.opendevelopmentcambodia.net)
  4. Optional custom webpages & direct PDF URLs in sources.json

Uploads validated PDFs (<= 25 MB, %PDF-) directly into MinIO bucket `weather-knowledge`.
Spring Boot's KnowledgeSyncScheduler auto-indexes them into PostgreSQL pgvector every 15 min
(or immediately via POST /api/v1/ai/documents/sync-minio).
"""

import io
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from minio import Minio

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "weather-knowledge")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

MAX_PDFS_PER_SOURCE = int(os.getenv("MAX_PDFS_PER_SOURCE", "200"))
TARGET_TOTAL_PDFS = int(os.getenv("TARGET_TOTAL_PDFS", "5000"))
CONCURRENCY = int(os.getenv("CONCURRENCY", "12"))
TIMEOUT = int(os.getenv("REQUEST_TIMEOUT_SEC", "20"))
DELAY_SEC = float(os.getenv("REQUEST_DELAY_SEC", "0.0"))
MAX_PDF_BYTES = 100 * 1024 * 1024  # Matches Spring Boot's 100 MB limit

WORLD_BANK_URL = "https://search.worldbank.org/api/v2/wds"
HDX_SEARCH_URL = "https://data.humdata.org/api/3/action/package_search"
ODC_SEARCH_URL = "https://data.opendevelopmentcambodia.net/api/3/action/package_search"
ODM_SEARCH_URL = "https://data.opendevelopmentmekong.net/api/3/action/package_search"
OPENALEX_URL = "https://api.openalex.org/works"
EUROPEPMC_URL = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"

HEADERS = {
    "User-Agent": "CambodiaWeatherKnowledgeScraper/1.0 (+https://localhost)"
}

SESSION = requests.Session()
SESSION.headers.update(HEADERS)
_adapter = HTTPAdapter(pool_connections=max(24, CONCURRENCY * 2), pool_maxsize=max(24, CONCURRENCY * 2))
SESSION.mount("http://", _adapter)
SESSION.mount("https://", _adapter)


def build_minio_client() -> Minio:
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
        print(f"[MinIO] Created bucket: {MINIO_BUCKET}")
    return client


def list_existing_keys(client: Minio) -> set[str]:
    existing = set()
    for obj in client.list_objects(MINIO_BUCKET, recursive=True):
        if obj.object_name:
            existing.add(obj.object_name)
    return existing


def sanitize_filename(prefix: str, name: str) -> str:
    clean = re.sub(r"\s+", " ", name).strip()
    clean = re.sub(r"[^a-zA-Z0-9._-]+", "_", clean).strip("_")
    if prefix:
        clean = f"{prefix}_{clean}"
    if clean.lower().endswith(".pdf"):
        clean = clean[:-4]
    clean = clean[:136].rstrip("._-")
    return f"{clean}.pdf"


def discover_world_bank_pdfs(query: str, limit: int) -> list[tuple[str, str]]:
    """Query World Bank Documents & Reports API with pagination for public Cambodia PDF reports."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    offset = 0
    page_size = 50
    try:
        while len(found) < limit and offset < 500:
            resp = requests.get(
                WORLD_BANK_URL,
                params={
                    "format": "json",
                    "qterm": query,
                    "count_exact": "Cambodia",
                    "rows": page_size,
                    "os": offset,
                    "fl": "display_title,pdfurl",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            docs = resp.json().get("documents", {})
            if not docs:
                break
            added_this_page = 0
            for doc in docs.values():
                if not isinstance(doc, dict):
                    continue
                pdf_url = doc.get("pdfurl")
                title = doc.get("display_title")
                if pdf_url and title:
                    pdf_url = pdf_url.replace("http://documents.worldbank.org", "https://documents.worldbank.org")
                    if pdf_url in seen:
                        continue
                    seen.add(pdf_url)
                    found.append((sanitize_filename("worldbank", title), pdf_url))
                    added_this_page += 1
                    if len(found) >= limit:
                        break
            if added_this_page == 0:
                break
            offset += page_size
    except Exception as exc:
        print(f"[WARN] World Bank query '{query}' failed: {exc}")
    return found


def discover_ckan_pdfs(api_url: str, prefix: str, query: str, limit: int) -> list[tuple[str, str]]:
    """Query CKAN Open Data portals (UN OCHA HDX, ODC, ODM) with pagination."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    start = 0
    page_size = 50
    try:
        while len(found) < limit and start < 500:
            resp = requests.get(
                api_url,
                params={"q": query, "rows": page_size, "start": start},
                headers=HEADERS,
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            results = resp.json().get("result", {}).get("results", [])
            if not results:
                break
            for pkg in results:
                pkg_title = pkg.get("title") or pkg.get("name") or prefix
                for res in pkg.get("resources", []):
                    fmt = (res.get("format") or "").upper()
                    url = res.get("url") or ""
                    if (fmt == "PDF" or url.lower().endswith(".pdf")) and url not in seen:
                        seen.add(url)
                        res_name = res.get("name") or pkg_title
                        found.append((sanitize_filename(prefix, res_name), url))
                        if len(found) >= limit:
                            return found
            if len(results) < page_size:
                break
            start += page_size
    except Exception as exc:
        print(f"[WARN] {prefix.upper()} query '{query}' failed: {exc}")
    return found


def discover_openalex_pdfs(query: str, limit: int) -> list[tuple[str, str]]:
    """Query OpenAlex API with pagination for open-access Cambodia agriculture/climate PDFs."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    page = 1
    try:
        while len(found) < limit and page <= 10:
            resp = requests.get(
                OPENALEX_URL,
                params={
                    "search": query,
                    "filter": "open_access.is_oa:true",
                    "per-page": 100,
                    "page": page,
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            results = resp.json().get("results", [])
            if not results:
                break
            for work in results:
                title = work.get("title") or "research-paper"
                best_loc = work.get("best_oa_location") or {}
                pdf_url = best_loc.get("pdf_url")
                if not pdf_url:
                    oa_url = (work.get("open_access") or {}).get("oa_url") or ""
                    if oa_url.lower().endswith(".pdf"):
                        pdf_url = oa_url
                if pdf_url and pdf_url not in seen:
                    seen.add(pdf_url)
                    found.append((sanitize_filename("openalex", title), pdf_url))
                    if len(found) >= limit:
                        return found
            if len(results) < 100:
                break
            page += 1
    except Exception as exc:
        print(f"[WARN] OpenAlex query '{query}' failed: {exc}")
    return found


def discover_europepmc_pdfs(query: str, limit: int) -> list[tuple[str, str]]:
    """Query Europe PMC open-access repository with cursorMark pagination."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    cursor = "*"
    pages = 0
    try:
        while len(found) < limit and pages < 10:
            resp = requests.get(
                EUROPEPMC_URL,
                params={
                    "query": f"{query} OPEN_ACCESS:y HAS_PDF:y",
                    "format": "json",
                    "pageSize": 100,
                    "cursorMark": cursor,
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            )
            resp.raise_for_status()
            data = resp.json()
            results = data.get("resultList", {}).get("result", [])
            if not results:
                break
            for item in results:
                pmcid = item.get("pmcid")
                title = item.get("title") or pmcid or "europepmc-paper"
                if pmcid and pmcid not in seen:
                    seen.add(pmcid)
                    pdf_url = f"https://europepmc.org/articles/{pmcid}?pdf=render"
                    found.append((sanitize_filename("europepmc", title), pdf_url))
                    if len(found) >= limit:
                        return found
            next_cursor = data.get("nextCursorMark")
            if not next_cursor or next_cursor == cursor:
                break
            cursor = next_cursor
            pages += 1
    except Exception as exc:
        print(f"[WARN] Europe PMC query '{query}' failed: {exc}")
    return found


def discover_webpage_pdfs(page_url: str, limit: int) -> list[tuple[str, str]]:
    """Scrape direct .pdf links from a given HTML page."""
    found: list[tuple[str, str]] = []
    try:
        resp = requests.get(page_url, headers=HEADERS, timeout=TIMEOUT)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")
        seen_urls: set[str] = set()
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            full_url = urljoin(page_url, href)
            if ".pdf" not in urlparse(full_url).path.lower():
                continue
            if full_url in seen_urls:
                continue
            seen_urls.add(full_url)
            label = a.get_text(strip=True) or Path(urlparse(full_url).path).name
            found.append((sanitize_filename("web", label), full_url))
            if len(found) >= limit:
                break
    except Exception as exc:
        print(f"[WARN] Webpage scrape '{page_url}' failed: {exc}")
    return found


def download_and_upload(
    client: Minio,
    existing_keys: set[str],
    lock: threading.Lock,
    folder: str,
    filename: str,
    url: str,
) -> str:
    object_key = f"{folder.strip('/')}/{filename}"
    with lock:
        if len(existing_keys) >= TARGET_TOTAL_PDFS:
            return "stopped"
        if object_key in existing_keys:
            return "skipped"

    try:
        resp = SESSION.get(url, timeout=TIMEOUT, stream=True)
        resp.raise_for_status()

        buf = io.BytesIO()
        total = 0
        for chunk in resp.iter_content(chunk_size=131072):
            if not chunk:
                continue
            total += len(chunk)
            if total > MAX_PDF_BYTES:
                print(f"[SKIP] Too large (>100MB): {url}")
                return "skipped"
            buf.write(chunk)

        pdf_bytes = buf.getvalue()
        if len(pdf_bytes) < 5 or not pdf_bytes.startswith(b"%PDF-"):
            print(f"[SKIP] Not a valid %PDF- file: {url}")
            return "skipped"

        with lock:
            if len(existing_keys) >= TARGET_TOTAL_PDFS:
                return "stopped"
            if object_key in existing_keys:
                return "skipped"

        client.put_object(
            MINIO_BUCKET,
            object_key,
            io.BytesIO(pdf_bytes),
            length=len(pdf_bytes),
            content_type="application/pdf",
        )
        with lock:
            existing_keys.add(object_key)
            count = len(existing_keys)
        print(f"[{count}/{TARGET_TOTAL_PDFS}] [OK] Uploaded {object_key} ({len(pdf_bytes):,} bytes)")
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)
        return "uploaded"
    except Exception as exc:
        print(f"[FAIL] {url} -> {exc}")
        return "failed"


def main() -> None:
    sources_path = Path(__file__).parent / "sources.json"
    sources = json.loads(sources_path.read_text(encoding="utf-8"))

    client = build_minio_client()
    existing_keys = list_existing_keys(client)
    print(f"[MinIO] Connected to {MINIO_ENDPOINT}/{MINIO_BUCKET} ({len(existing_keys)} existing objects, workers={CONCURRENCY})")

    stats = {"uploaded": 0, "skipped": 0, "failed": 0}
    lock = threading.Lock()

    def process_batch(folder: str, items: list[tuple[str, str]]) -> bool:
        pending = []
        seen_batch: set[str] = set()
        with lock:
            for fname, url in items:
                key = f"{folder.strip('/')}/{fname}"
                if key in existing_keys or key in seen_batch:
                    stats["skipped"] += 1
                    continue
                seen_batch.add(key)
                pending.append((fname, url))

        if not pending:
            return len(existing_keys) >= TARGET_TOTAL_PDFS

        with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
            futures = [
                pool.submit(download_and_upload, client, existing_keys, lock, folder, fname, url)
                for fname, url in pending
            ]
            for fut in as_completed(futures):
                outcome = fut.result()
                if outcome in stats:
                    with lock:
                        stats[outcome] += 1
                with lock:
                    if len(existing_keys) >= TARGET_TOTAL_PDFS:
                        for f in futures:
                            f.cancel()
                        print(f"\n[TARGET REACHED] {len(existing_keys)}/{TARGET_TOTAL_PDFS} PDFs in MinIO — stopping cleanly.")
                        return True
        return len(existing_keys) >= TARGET_TOTAL_PDFS

    # 1. World Bank Documents & Reports (Cambodia)
    for item in sources.get("world_bank_queries", []):
        query = item["query"]
        folder = item.get("folder", "agriculture")
        print(f"\n--- World Bank: '{query}' -> {folder}/ ---")
        if process_batch(folder, discover_world_bank_pdfs(query, MAX_PDFS_PER_SOURCE)):
            break

    # 2. UN OCHA Humanitarian Data Exchange (HDX)
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("hdx_queries", []):
            query = item["query"]
            folder = item.get("folder", "flood")
            print(f"\n--- UN OCHA HDX: '{query}' -> {folder}/ ---")
            if process_batch(folder, discover_ckan_pdfs(HDX_SEARCH_URL, "hdx", query, MAX_PDFS_PER_SOURCE)):
                break

    # 3. Open Development Cambodia (ODC)
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("odc_queries", []):
            query = item["query"]
            folder = item.get("folder", "agriculture")
            print(f"\n--- ODC: '{query}' -> {folder}/ ---")
            if process_batch(folder, discover_ckan_pdfs(ODC_SEARCH_URL, "odc", query, MAX_PDFS_PER_SOURCE)):
                break

    # 4. Open Development Mekong (ODM — Mekong / Tonle Sap / 3S / Cambodia)
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("odm_queries", []):
            query = item["query"]
            folder = item.get("folder", "flood")
            print(f"\n--- ODM: '{query}' -> {folder}/ ---")
            if process_batch(folder, discover_ckan_pdfs(ODM_SEARCH_URL, "odm", query, MAX_PDFS_PER_SOURCE)):
                break

    # 5. OpenAlex Open-Access Research (CDRI Cambodia, rice, climate, Mekong flood, coastal)
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("openalex_queries", []):
            query = item["query"]
            folder = item.get("folder", "agriculture")
            print(f"\n--- OpenAlex: '{query}' -> {folder}/ ---")
            if process_batch(folder, discover_openalex_pdfs(query, MAX_PDFS_PER_SOURCE)):
                break

    # 6. Europe PMC Open-Access Science (Cambodia climate health, heat, dengue, rice/soil)
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("europepmc_queries", []):
            query = item["query"]
            folder = item.get("folder", "weather")
            print(f"\n--- Europe PMC: '{query}' -> {folder}/ ---")
            if process_batch(folder, discover_europepmc_pdfs(query, MAX_PDFS_PER_SOURCE)):
                break

    # 7. Custom HTML pages containing .pdf links
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("web_pages", []):
            page_url = item["url"]
            folder = item.get("folder", "agriculture")
            print(f"\n--- Webpage: {page_url} -> {folder}/ ---")
            if process_batch(folder, discover_webpage_pdfs(page_url, MAX_PDFS_PER_SOURCE)):
                break

    # 8. Direct PDF URLs
    if len(existing_keys) < TARGET_TOTAL_PDFS:
        for item in sources.get("direct_pdfs", []):
            url = item["url"]
            folder = item.get("folder", "agriculture")
            fname = sanitize_filename("direct", item.get("filename") or Path(urlparse(url).path).name or "document.pdf")
            if process_batch(folder, [(fname, url)]):
                break

    print(f"\nDone! uploaded={stats['uploaded']}, skipped={stats['skipped']}, failed={stats['failed']}")
    print("Spring Boot will auto-index new PDFs into pgvector within 15 min (or call POST /api/v1/ai/documents/sync-minio).")


if __name__ == "__main__":
    main()

# Cambodia Weather & Agriculture PDF Scraper → MinIO

Collects public Cambodia agriculture, rice, climate, flood, and marine PDFs from **3 verified open-data APIs** (no API keys required) and uploads them directly into your **MinIO** bucket (`weather-knowledge`):

1. **World Bank Documents & Reports API** (`search.worldbank.org/api/v2/wds`) — Cambodia rice, agriculture, climate change, Mekong flood & fisheries reports.
2. **UN OCHA Humanitarian Data Exchange / HDX** (`data.humdata.org`) — Cambodia flood, drought & climate risk technical documentation.
3. **Open Development Cambodia / ODC** (`data.opendevelopmentcambodia.net`) — local Cambodia agriculture, Mekong, climate & coastal datasets.
4. **Custom Webpages & Direct PDFs** — configurable in `sources.json`.

Spring Boot (`KnowledgeSyncScheduler`) automatically detects new/updated PDFs in MinIO every **15 minutes** (or on demand via `POST /api/v1/ai/documents/sync-minio`) and indexes them into **PostgreSQL `pgvector`** for cited AI answers.

## Quick Run (Windows PowerShell)

```powershell
cd D:\CSTADPreUniversityTraining\ITP\testing\competition\pdfwraping
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scrape_to_minio.py
```

> **Folder auto-tagging:** PDFs uploaded into `agriculture/RICE_WET/`, `weather/`, `flood/`, `marine/`, or `health/` are automatically tagged with `category` and `cropCode` by Spring Boot.

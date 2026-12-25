# PDF library for the AI advisor

Collects public PDFs about farming, weather, floods and the coast of Cambodia and saves them in the MinIO bucket
`weather-knowledge`. The backend looks there every 15 minutes and prepares new PDFs for the AI.

## Run it (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env      # then fill in the MinIO address, user and password
python scrape_to_minio.py --dry-run
python scrape_to_minio.py
```

`--dry-run` only searches and writes `report.csv`. Open that file in Excel first: it lists every PDF that was found, and why it
would be saved or left out. `--max-new 50` stops after 50 new PDFs.

## Where the PDFs come from (`sources.json`)

| Name | Catalogue | Licence |
|---|---|---|
| `odc`, `odm` | Open Development Cambodia and Mekong. Search with Khmer words to find Khmer documents | noted, often not stated |
| `openalex`, `europepmc` | Research papers with Cambodia in the title or summary | only papers that allow commercial use |
| `worldbank` | World Bank reports about Cambodia | noted as not stated |

## What is left out

- Not about Cambodia, or not about farming, weather, water, the coast or health in heat
- Papers of projects and offices: procurement, audits, status reports, laws, letters, land concessions
- A licence that forbids commercial use. The website sells plans
- Files above 25 MB, because the backend skips them
- Scans without text and Khmer PDFs with old fonts, because the AI cannot read them
- Copies: the same link, the same file, or the same paper in two catalogues

## What is remembered

`_catalogue.json` in the bucket holds the title, link, licence, language and year of each PDF. A PDF that is deleted on the
admin page is not downloaded again. PDFs that were saved before this file existed have no entry and are never replaced.

## Tests

```powershell
python -m unittest
```

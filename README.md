# Legal Doctrine – Data Engineer Coding Challenge (60–90 min)

## Goal
Assess practical data engineering skills on a small, realistic dataset (no internet required). You may use Python (Pandas/PySpark), or SQL-only reasoning where asked.

## Deliverables
1. **ETL script (Python)** that:
   - Reads `data/raw/legal_docs.jsonl` and `data/raw/manifest.csv`.
   - Normalizes `publication_date` to ISO `YYYY-MM-DD` (handle formats like `01/06/2024`, `2024-06-01 12:00:00`, etc.).
   - Normalizes `language` to one of: `fr`, `ar`, `en` (map variants such as `FR`, `fr-FR`, `Arabic`, `english`, trim spaces).
   - Ensures `act_number` is present if extractable from title/text (regex like `\b(20\d{2}-\d{1,3})\b`). If missing, leave null.
   - Extracts `articles`: split `raw_text` at lines starting with `Article N` and produce an array of `{number, text}`.
   - Computes `sha256` of `raw_text`.
   - Writes a **normalized JSON Lines** file to `data/normalized/acts.jsonl` following `reference/schemas/normalized_acts.schema.json` (ignore `created_at`).

2. **Data quality report (markdown or text)** summarizing:
   - Number of docs by country and by normalized language.
   - Count of records with missing `act_number`.
   - Any anomalies you notice (duplicates, odd dates, OCR-like artifacts).

3. **(Reasoning only) SQL section** – Assume a table `requests_log(request_id, country, status, ts, url, bytes_downloaded)`:
   - a) Return **unique** requests per country with `status='200'` on `2024-06-01` (normalize timestamp if needed).
   - b) Top 3 countries by **total bytes_downloaded** (treat null as 0).
   - c) Detect **suspected duplicates** by `request_id` occurring more than once.

4. **(Optional, brief)**: Describe how you would schedule & monitor this pipeline (e.g., Airflow DAG tasks, basic checks).

## Files
- `data/raw/legal_docs.jsonl` – 10 messy legal act records
- `data/raw/requests_log.csv` – ingestion logs with dupes and mixed timestamps
- `data/raw/manifest.csv` – expected language by `doc_id` (for basic cross-checks)
- `reference/schemas/normalized_acts.schema.json` – target schema

Good luck!
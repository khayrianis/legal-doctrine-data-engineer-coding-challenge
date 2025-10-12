# Legal Doctrine – Data Engineer Coding Challenge (60–90 min)

# 1) Setup
- Install [uv](https://docs.astral.sh/uv/) (fast Python package manager) if you don’t already have it:
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   # or: pip install uv
   ```
- From the project root, create the virtual environment and install dependencies:
   ```bash
   uv sync
   ```
   This will create a local `.venv`. Activate it before running anything:
   ```bash
   source .venv/bin/activate
   ```

# 2) ETL
## Task 1/2/3
- Deliverables 1–3 are all contained in `notebooks/etl.py`, which is a [Marimo](https://docs.marimo.io/) notebook:
   1. ETL script (Python)
   2. Data quality report (Markdown/Text)
   3. Reasoning-only SQL section

- About Marimo (reactive execution):
   - Marimo notebooks are reactive. If you run or change a cell that defines variables used elsewhere, all dependent cells will re-execute automatically.
   - You only need to run the first cell—everything downstream will update and run automatically.

- What the notebook does:
   - Extracts and transforms `data/raw/legal_docs.jsonl` and `data/raw/manifest.csv`.
   - Normalizes dates, languages, act numbers, and articles; computes `sha256`; and writes `data/normalized/acts.jsonl` compliant with `reference/schemas/normalized_acts.schema.json`.
   - Produces the data quality summary [data_quality_report.md](data/normalized/data_quality_report.md) and the reasoning-only SQL answers [sql_requests_log.md](data/normalized/sql_requests_log.md) inline in the notebook.

- Launch options with the environment active:
   - See results only (non-interactive):
      ```bash
      uv run marimo run notebooks/etl.py
      ```
   - Open the interactive notebook editor (code + results):
      ```bash
      uv run marimo edit notebooks/etl.py
      ```
## Task 4
- We use [Dagster](https://dagster.io/) to orchestrate the ETL workflow (assets, jobs, checks).
- Orchestration code lives in:
   - `src/legal_doctrine_data_engineer_coding_challenge/defs/assets.py` (core assets)
   - Additional wiring under `src/legal_doctrine_data_engineer_coding_challenge/defs/` (jobs, resources, schedules)
- Run options after activating the environment:
   - Start the UI to explore and test the pipeline:
      ```bash
      dagster dev
      ```
   - Or run via the CLI to launch jobs directly (see job names and exact commands in [WORKFLOWS.md](src/legal_doctrine_data_engineer_coding_challenge/README.md).
- For detailed guidance on assets, jobs, schedules, checks, and exact CLI commands, see [WORKFLOWS.md](src/legal_doctrine_data_engineer_coding_challenge/README.md).

# 3) Scraping

## Overview
The scraping module provides a complete pipeline for extracting, downloading, parsing, and summarizing legal documents from the **Journal Officiel de la République Algérienne (JORADP)**.

## Features
- 🔍 **Metadata Extraction**: Scrape document metadata from JORADP website
- 📥 **Concurrent Downloads**: Parallel PDF downloads with retry mechanism
- 📄 **Text Parsing**: Extract text from PDFs (supports both French and Arabic)
- 🤖 **AI Summarization**: Generate summaries using ChatGPT via browser automation
- 🔄 **Full Pipeline**: Automated end-to-end workflow

## Quick Start

### 1. Install Camoufox Browser
After running `uv sync`, you need to install the Camoufox browser for the summarization feature:

```bash
python -m camoufox fetch
```

### 2. Run the Complete Pipeline

```bash
# Extract, download, parse, and summarize documents for 2025
python -m scraper.main pipeline --year 2025
```

This single command will:
1. Extract document metadata from JORADP
2. Download all PDFs concurrently
3. Parse text from the downloaded PDFs
4. Generate AI-powered summaries using ChatGPT

### 3. Run Individual Steps

You can also run each step separately:

```bash
# Extract metadata only
python -m scraper.main extract --year 2025

# Download PDFs only
python -m scraper.main download --year 2025

# Parse text from PDFs only
python -m scraper.main parse --year 2025

# Generate summaries only
python -m scraper.main summarize --year 2025
```

## Output

All data is stored in `data/joradp/`:
- **Metadata & Results**: `joradp_2025.ndjson` (NDJSON format with all document info, text, and summaries)
- **Downloaded PDFs**: `downloads/2025/*.pdf`

## Module Structure

```
src/scraper/
├── __init__.py          # Package initialization
├── config.py            # Configuration (URLs, timeouts, paths)
├── main.py              # CLI interface and pipeline orchestration
├── utils.py             # Core functions (parsing, downloading, summarizing)
└── README.md            # Detailed documentation
```

## Advanced Usage

### Custom Configuration

```bash
# Run with custom settings
python -m scraper.main pipeline --year 2025 \
  --retries 5 \
  --retry-delay 3 \
  --concurrent 10 \
  --max-pages 3 \
  --concurrent-summarizations 1
```

### Available Options
- `--retries`: Maximum retry attempts for failed operations (default: 3)
- `--retry-delay`: Seconds to wait between retries (default: 0)
- `--concurrent`: Number of concurrent downloads (default: 5)
- `--timeout`: Download timeout in seconds (default: 30)
- `--max-pages`: Pages to extract from each PDF (default: 2)
- `--concurrent-summarizations`: Concurrent summarization tasks (default: 1)

## Important Notes

⚠️ **Text Extraction Strategy**
- Starts from **page index 3** (4th page) to skip cover/admin pages
- Extracts only **2 pages by default** to avoid exceeding ChatGPT context limits
- Focus is on demonstrating the **complete workflow** rather than perfect extraction accuracy
- For production use, analyze sample PDFs to determine optimal page ranges

⚠️ **Rate Limiting**
- Keep `--concurrent-summarizations` at 1 to avoid ChatGPT rate limits
- You need access to ChatGPT (https://chatgpt.com/)

## Documentation

For complete documentation including:
- Detailed installation instructions
- Command reference with all options
- Architecture and data flow diagrams
- Troubleshooting guide
- Output schema documentation

See the comprehensive guide: **[SCRAPER.md](src/scraper/README.md)**

## Example Workflow

```bash
# 1. Activate the virtual environment
source .venv/bin/activate

# 2. Install Camoufox browser (one-time setup)
python -m camoufox fetch

# 3. Run the complete scraping pipeline
python -m scraper.main pipeline --year 2025

# 4. Check the output
ls data/joradp/
# joradp_2025.ndjson (metadata + text + summaries)
# downloads/2025/*.pdf (downloaded PDFs)
```

## Scraper Code Location

- **Source Code**: `src/scraper/`
- **Configuration**: Edit `src/scraper/config.py` for custom settings
- **Full Documentation**: `src/scraper/README.md`

---

# 4) Data & Results

## Committed Data Files

📦 **Note**: This repository includes generated data and results that are normally **not recommended** to commit to version control. However, they are included here for **quick review and validation** purposes.

### ETL Results
The following ETL output files are committed for easy verification:
- `data/normalized/acts.jsonl` - Normalized legal acts (compliant with schema)
- `data/normalized/data_quality_report.md` - Data quality analysis and statistics
- `data/normalized/sql_requests_log.md` - SQL reasoning and query explanations
- `data/raw/legal_docs.jsonl` - Raw input data
- `data/raw/manifest.csv` - Manifest file

### Scraper Results
The following scraper output files are committed for demonstration:
- `data/joradp/joradp_2025.ndjson` - Scraped metadata, text, and summaries
- `data/joradp/downloads/2025/*.pdf` - Downloaded PDF files (sample)

### Why Data is Committed

✅ **Quick Verification**: Allows reviewers to immediately see results without running the entire pipeline  
✅ **Reproducibility Check**: Serves as reference output to verify code reproducibility  
✅ **Demo Purposes**: This is a coding challenge submission, not production code



# 5) Development Workflow

## Pre-commit Hooks

This project uses **pre-commit hooks** to maintain code quality and consistency.

### Setup Pre-commit

```bash
# Install pre-commit hooks (one-time setup)
uv run pre-commit install
```

### What Pre-commit Does

The hooks automatically run before each commit to:
- ✅ Format code with `ruff format`
- ✅ Lint code with `ruff check`
- ✅ Check for trailing whitespace
- ✅ Ensure files end with newline
- ✅ Validate YAML/JSON syntax

### Running Pre-commit

```bash
# Automatically runs on git commit
git commit -m "your message"

# Or run manually on all files
uv run pre-commit run --all-files

# Or run on specific files
uv run pre-commit run --files src/scraper/main.py
```

### Before Pushing Changes

⚠️ **IMPORTANT**: Always run pre-commit checks before pushing:

```bash
# 1. Run pre-commit on all changed files
uv run pre-commit run --all-files

# 2. Fix any issues reported

# 3. Commit your changes
git add .
git commit -m "your commit message"

# 4. Push to repository
git push
```

### Skipping Pre-commit (Not Recommended)

If you absolutely need to skip pre-commit (not recommended):

```bash
git commit --no-verify -m "your message"
```

**Only skip in emergencies!** Always fix issues properly.

---

# 6) Project Structure

```
legal-doctrine-data-engineer-coding-challenge/
├── data/                           # Data files (committed for demo)
│   ├── joradp/                    # Scraper output
│   │   ├── joradp_2025.ndjson
│   │   └── downloads/2025/
│   ├── normalized/                # ETL output
│   │   └── acts.jsonl
│   └── raw/                       # Raw input data
│       ├── legal_docs.jsonl
│       └── manifest.csv
├── notebooks/
│   └── etl.py                     # Marimo notebook (ETL tasks 1-3)
├── src/
│   ├── legal_doctrine_data_engineer_coding_challenge/
│   │   └── defs/                  # Dagster orchestration (task 4)
│   └── scraper/                   # Scraping module (task 5)
│       ├── main.py
│       ├── utils.py
│       ├── config.py
│       └── README.md
├── .pre-commit-config.yaml        # Pre-commit configuration
├── pyproject.toml                 # Project dependencies
└── README.md                      # This file
```

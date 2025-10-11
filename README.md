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
   - Produces the data quality summary and the reasoning-only SQL answers inline in the notebook.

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
   - Or run via the CLI to launch jobs directly (see job names and exact commands in [WORKFLOWS.md](src/legal_doctrine_data_engineer_coding_challenge/WORKFLOWS.md).
- For detailed guidance on assets, jobs, schedules, checks, and exact CLI commands, see [WORKFLOWS.md](src/legal_doctrine_data_engineer_coding_challenge/WORKFLOWS.md).

# 3) Scraping
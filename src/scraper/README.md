[← Back to README](../../README.md)

# Legal Documents Scraper

A comprehensive scraper for extracting, downloading, parsing, and summarizing legal documents from the **Journal Officiel de la République Algérienne (JORADP)**.

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
- [Important Notice](#important-notice)
- [Commands](#commands)
- [Examples](#examples)
- [Architecture](#architecture)

## Features

- 🔍 **Extract**: Scrape document metadata from JORADP website
- 📥 **Download**: Concurrent PDF downloads with retry mechanism
- 📄 **Parse**: Extract text from PDFs (French and Arabic support)
- 🤖 **Summarize**: AI-powered summarization using ChatGPT
- 🔄 **Pipeline**: Complete automated workflow
- ⚡ **Concurrent Processing**: Configurable parallelism for downloads and summarization
- 🔁 **Retry Mechanism**: Automatic retries for failed operations

## Installation

### Prerequisites

- Python 3.10+
- UV package manager (or pip)

### Step 1: Install Python Dependencies

```bash
# Using UV (recommended)
uv sync
```

This will install all required Python packages, including Camoufox.

### Step 2: Install Camoufox Browser

**Camoufox** is required for the summarization feature as it provides browser automation to interact with ChatGPT.

After running `uv sync`, the Camoufox **package** is installed, but you still need to install the Camoufox **browser** itself.

#### Install the Browser

```bash
# Fetch and install the Camoufox browser
python -m camoufox fetch
```

For more detailed installation instructions and troubleshooting, see the [official Camoufox installation guide](https://camoufox.com/python/installation/).




## Usage

The scraper can be run as a Python module:

```bash
python -m scraper.main <command> [options]
```

### Quick Start - Run Complete Pipeline

```bash
# Run the complete pipeline for year 2025
python -m scraper.main pipeline --year 2025
```

This will:
1. Extract document metadata
2. Download PDFs
3. Parse text from PDFs
4. Generate AI summaries

## Important Notice

⚠️ **Text Extraction Approach**

This scraper **intentionally does not focus on accuracy of PDF text extraction**. Here's why:

- **Unknown Document Structure**: Without detailed knowledge of which sections contain the main legal content, it's difficult to extract precisely the relevant text.
  
- **Simple Extraction Strategy**: The current implementation:
  - Starts from **page index 3** (the 4th page)
  - Extracts only **2 pages** by default
  - Skips the first 3 pages (cover, table of contents, administrative info)

- **Context Length Limitation**: This approach prevents exceeding ChatGPT's context window during summarization.

- **Focus on Workflow**: The primary goal is to demonstrate a **complete end-to-end workflow** (extract → download → parse → summarize) rather than perfect text extraction.

**For Production Use**: You should analyze sample PDFs from JORADP to determine:
- Which pages contain the actual legal text
- Whether there are consistent patterns across documents
- If OCR or more sophisticated parsing is needed
- Optimal page ranges for different document types

You can customize the extraction by using the `--max-pages` parameter:

```bash
# Extract 5 pages starting from page 3
python -m scraper.main parse --year 2025 --max-pages 5
```

## Commands

### 1. `pipeline` - Complete Workflow

Runs the entire process: extract → download → parse → summarize

```bash
python -m scraper.main pipeline --year 2025 [options]
```

**Options:**
- `--year`: Year of documents to process (required)
- `--retries`: Max retry attempts (default: 3)
- `--retry-delay`: Seconds between retries (default: 0)
- `--max-pages`: Pages to extract from PDFs (default: 2)
- `--concurrent`: Concurrent downloads (default: 5)
- `--timeout`: Download timeout in seconds (default: 30)
- `--concurrent-summarizations`: Concurrent summarizations (default: 1)

### 2. `extract` - Metadata Extraction

Extract document metadata from JORADP website.

```bash
python -m scraper.main extract --year 2025
```

**Output**: NDJSON file with document metadata at `data/joradp/joradp_2025.ndjson`

### 3. `download` - Download PDFs

Download PDF documents (requires extracted metadata).

```bash
python -m scraper.main download --year 2025 [options]
```

**Options:**
- `--concurrent`: Number of concurrent downloads (default: 5)
- `--timeout`: Download timeout in seconds (default: 30)

**Output**: PDFs saved to `data/joradp/downloads/2025/`

### 4. `parse` - Extract Text

Parse text from downloaded PDFs.

```bash
python -m scraper.main parse --year 2025 [options]
```

**Options:**
- `--max-pages`: Number of pages to extract (default: 2)

**Note**: Always starts from page index 3.

### 5. `summarize` - Generate Summaries

Summarize parsed documents using ChatGPT.

```bash
python -m scraper.main summarize --year 2025 [options]
```

**Options:**
- `--concurrent-summarizations`: Concurrent tasks (default: 1)

⚠️ **Recommendation**: Keep concurrency at 1 to avoid ChatGPT rate limits.

## Examples

### Basic Pipeline

```bash
# Run complete pipeline with defaults
python -m scraper.main pipeline --year 2025
```

### Pipeline with Custom Settings

```bash
# Custom retry, delay, and concurrency
python -m scraper.main pipeline --year 2025 \
  --retries 5 \
  --retry-delay 3 \
  --concurrent 10 \
  --max-pages 3 \
  --concurrent-summarizations 1
```

### Step-by-Step Execution

```bash
# Step 1: Extract metadata
python -m scraper.main extract --year 2025

# Step 2: Download PDFs
python -m scraper.main download --year 2025 --concurrent 10

# Step 3: Parse text
python -m scraper.main parse --year 2025 --max-pages 3

# Step 4: Generate summaries
python -m scraper.main summarize --year 2025
```

### Parse Only Specific Documents

```bash
# Extract more pages for detailed analysis
python -m scraper.main parse --year 2025 --max-pages 5
```

### Re-summarize Documents

```bash
# If you want to re-run summarization
# (Will only process documents that aren't already summarized)
python -m scraper.main summarize --year 2025
```

## Architecture

### Directory Structure

```
src/scraper/
├── __init__.py          # Package initialization
├── config.py            # Configuration settings
├── main.py              # CLI and main workflow
├── utils.py             # Utility functions
└── README.md            # This file

data/joradp/
├── joradp_2025.ndjson   # Document metadata and results
└── downloads/
    └── 2025/            # Downloaded PDFs
        ├── F202501.pdf
        ├── A202501.pdf
        └── ...
```

### Data Flow

```
1. EXTRACT
   JORADP Website → HTML Parser → Metadata (NDJSON)

2. DOWNLOAD
   Metadata → Async HTTP Client → PDFs (saved to disk)

3. PARSE
   PDFs → PyPDF Reader → Text Extraction → Updated NDJSON

4. SUMMARIZE
   Text → Camoufox + ChatGPT → AI Summary → Final NDJSON
```

### Output Schema

Each document in the NDJSON file contains:

```json
{
  "id": "F202501",
  "url": "https://www.joradp.dz/FTP/JO-FRANCAIS/2025/F202501.pdf",
  "title": "Journal N°1",
  "language": "fr",
  "date": "2025-01-07",
  "output_path": "/path/to/F202501.pdf",
  "is_downloaded": true,
  "is_parsed": true,
  "is_summarized": true,
  "text": "Extracted text content...",
  "summary": "AI-generated summary...",
  "created_at": "2025-10-12T10:30:00",
  "updated_at": "2025-10-12T11:45:00"
}
```

## Configuration

Edit `config.py` to customize:

- `BASE_URL`: JORADP website URL
- `CONCURRENT_DOWNLOADS`: Default concurrent downloads
- `DOWNLOAD_TIMEOUT`: Default timeout for downloads
- `DATA_DIR`: Output directory path


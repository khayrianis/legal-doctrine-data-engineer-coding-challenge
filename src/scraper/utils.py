"""Utility functions for the scraper."""

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List

import aiofiles
import arabic_reshaper
import polars as pl
from bidi.algorithm import get_display
from camoufox.async_api import AsyncCamoufox
from curl_cffi.requests import AsyncSession, Response
from pypdf import PdfReader
from selectolax.parser import HTMLParser

from .config import config


def parse_html_for_documents(
    parsed_html: HTMLParser, year: int
) -> List[Dict[str, str]]:
    """
    Parse the HTML to extract document metadata.

    Args:
        parsed_html: Parsed HTML document
        year: Year of the documents

    Returns:
        List of tuples containing (id, url, title, language, date)

    Raises:
        ValueError: If HTML structure is unexpected or has changed
    """
    select_nodes = parsed_html.css("select[name='znjo'] > option")
    a_nodes = parsed_html.css("table[border='1'] a")

    if not (select_nodes and a_nodes and len(a_nodes) == (len(select_nodes) - 1)):
        raise ValueError("HTML structure has changed or is unexpected.")

    # Filter (5 earliest, 5 mid-range, 5 recent) and remove duplicated
    earliest = a_nodes[:5]
    recent = a_nodes[-5:]
    mid_index = (len(a_nodes) - 1) // 2
    mid_range = a_nodes[mid_index : mid_index + 5]
    select_a_nodes = set(earliest + recent + mid_range)

    data = []
    for a_node in select_a_nodes:
        doc_number = (
            a_node.attrs["href"].strip("javascript:MaxWin('").strip("'')").strip()
        )
        # The formula to calculate the day of month is 7*(row_index)+(column_index)
        # row_index starts from 0 and column_index starts from 1
        tr_node = a_node.parent.parent
        td_nodes = tr_node.css("td")
        td_index = td_nodes.index(a_node.parent) + 1

        tbody_node = tr_node.parent
        tr_nodes = tbody_node.css("tr")
        tr_index = tr_nodes.index(tr_node) - 1  # -1 to account for month row

        day = 7 * tr_index + td_index
        month_str = tbody_node.css_first("tr").text(strip=True).split(" ")[0].strip()
        month = config.MONTH_NUM[month_str]

        data.extend(
            [
                {
                    "id": f"F{year}{doc_number}",
                    "url": f"{config.BASE_URL}/FTP/JO-FRANCAIS/{year}/F{year}{doc_number}.pdf",
                    "title": f"Journal N°{int(doc_number)}",
                    "language": "fr",
                    "date": f"{day}-{month}-{year}",
                    "output_path": None,
                    "is_downloaded": False,
                    "is_parsed": False,
                    "is_summarized": False,
                    "text": None,
                    "summary": None,
                    "created_at": datetime.now(),
                    "updated_at": datetime.now(),
                },
                {
                    "id": f"A{year}{doc_number}",
                    "url": f"{config.BASE_URL}/FTP/JO-ARABE/{year}/A{year}{doc_number}.pdf",
                    "title": f"الجريدة رقم{int(doc_number)}",
                    "language": "ar",
                    "date": f"{day}-{month}-{year}",
                    "output_path": None,
                    "is_downloaded": False,
                    "is_parsed": False,
                    "is_summarized": False,
                    "text": None,
                    "summary": None,
                    "created_at": datetime.now(),
                    "updated_at": datetime.now(),
                },
            ]
        )
    return data


async def download_single_document(
    session: AsyncSession,
    semaphore: asyncio.Semaphore,
    doc_id: str,
    url: str,
    output_path: Path,
) -> Dict[str, str]:
    """
    Download a single document and save it to the output path using streaming.

    Args:
        session: Async HTTP session
        semaphore: Semaphore for concurrency control
        doc_id: Document identifier
        url: URL to download from
        output_path: Path to save the downloaded file

    Returns:
        True if download was successful, False otherwise
    """
    async with semaphore:
        try:
            response: Response = await session.get(url, stream=True)
            response.raise_for_status()

            if response.status_code == 200:
                # Stream download and write in chunks (memory efficient)
                async with aiofiles.open(output_path, "wb") as f:
                    async for chunk in response.aiter_content(
                        chunk_size=config.CHUNK_SIZE
                    ):
                        if chunk:  # Filter out keep-alive new chunks
                            await f.write(chunk)

                print(f"Downloaded document path={str(output_path)}")
                return {
                    "id": doc_id,
                    "output_path": str(output_path),
                    "is_downloaded": True,
                    "updated_at": datetime.now(),
                }
            else:
                print(
                    f"Failed to download document, status_code={response.status_code}"
                )
                return {"id": doc_id, "updated_at": datetime.now}
        except Exception as e:
            print(f"Error downloading document, error={str(e)}")
            return {"id": doc_id, "updated_at": datetime.now()}


def save_dataframe_to_ndjson(df: pl.DataFrame, filepath: Path) -> None:
    """
    Save a Polars DataFrame to NDJSON format.

    Args:
        df: Polars DataFrame to save
        filepath: Path to save the file
    """
    df.write_ndjson(filepath)
    print(f"Saved dataframe  path={str(filepath)}, rows={len(df)}")


def load_dataframe_from_ndjson(filepath: Path) -> pl.DataFrame:
    """
    Load a Polars DataFrame from NDJSON format.

    Args:
        filepath: Path to the NDJSON file

    Returns:
        Loaded Polars DataFrame
    """
    if not filepath.exists():
        raise FileNotFoundError(f"File not found: {filepath}")

    return pl.read_ndjson(filepath)


def extract_text_from_pdf(pdf_path: Path, language: str, max_pages: int = 2) -> str:
    """
    Extract text from a PDF file.

    Args:
        pdf_path: Path to the PDF file
        language: Language of the document ('fr' or 'ar')
        max_pages: Maximum number of pages to extract (default: 2)

    Returns:
        Extracted text content
    """
    try:
        reader = PdfReader(pdf_path)
        text = ""

        # Always start from page index 3 and extract max_pages
        start_page = 3
        end_page = min(start_page + max_pages, len(reader.pages))

        pages_to_extract = reader.pages[start_page:end_page]

        if language == "fr":
            for page in pages_to_extract:
                # For French documents, use layout mode
                page_text = page.extract_text(extraction_mode="layout")
                text += page_text + "\n"
        elif language == "ar":
            # For Arabic documents, use reshaper and bidi
            for page in pages_to_extract:
                page_text = page.extract_text()
                reshaped_text = arabic_reshaper.reshape(page_text)
                bidi_text = get_display(reshaped_text)
                text += bidi_text + "\n"
        else:
            raise ValueError(f"Unsupported language: {language}")

        return text.strip()

    except Exception as e:
        print(f"Error extracting text from {pdf_path}: {str(e)}")
        return ""


async def summarize_single_document(
    semaphore: asyncio.Semaphore,
    doc_id: str,
    text: str,
    language: str,
) -> Dict[str, str]:
    """
    Summarize a single document using ChatGPT via Camoufox browser automation.

    Args:
        semaphore: Semaphore for concurrency control
        doc_id: Document identifier
        text: Text content to summarize
        language: Language of the document ('fr' or 'ar')

    Returns:
        Dictionary with document id, summary, is_summarized status, and updated_at timestamp
    """
    async with semaphore:
        try:
            # Build the prompt
            language_name = "Arabic" if language == "ar" else "French"
            prompt = f"""**Prompt:**

You are an expert legal document summarizer specialized in *bilingual Algerian legal texts* (French and Arabic) published in the **Journal Officiel de la République Algérienne**.
Your goal is to generate a concise, structured summary suitable for **semantic indexing in a Retrieval-Augmented Generation (RAG) pipeline**.

Follow these rules carefully:

1. Identify the **document type** (e.g., *Décret présidentiel, Décret exécutif, Loi, Arrêté,* etc.).
2. Extract and include key **metadata**:
   * Number and date of the decree or law
   * Issuing authority (e.g., *Président de la République*, *Premier ministre*, etc.)
   * Subject or purpose (e.g., budget allocation, institutional creation, appointment, regulation, etc.)
3. Summarize the **main provisions**:
   * What the decree or law establishes, authorizes, or regulates
   * The institutions, ministries, or actors affected
   * Any financial, administrative, or legal implications
4. Produce a summary of the input text in the same language as the text itself.
5. Keep the summary **between 100 and 150 words** and **neutral in tone**.

**Output format:**

```json
{{"summary": "[clear, structured summary in {language_name}]"}}
```

---

📄 **Text to summarize:**

```
{text}
```
"""

            # Use Camoufox to interact with ChatGPT
            async with AsyncCamoufox(headless=True) as browser:
                page = await browser.new_page()
                await page.goto("https://chatgpt.com/", wait_until="networkidle")

                # Wait for prompt textarea
                await page.wait_for_selector("#prompt-textarea", timeout=10000)

                # Inject the prompt into the textarea
                escaped_prompt = json.dumps(prompt)
                await page.evaluate(f"""
                    const textarea = document.querySelector('#prompt-textarea');
                    const p = textarea.querySelector('p');
                    if (p) {{
                        p.textContent = {escaped_prompt};
                        textarea.dispatchEvent(new Event('input', {{ bubbles: true }}));
                    }}
                """)

                # Submit the prompt
                submit_button = await page.wait_for_selector(
                    "#composer-submit-button", state="visible"
                )
                await submit_button.click()

                # Wait for response
                await page.wait_for_selector("button[aria-label='More actions']")

                # Extract the response
                response_area = await page.wait_for_selector(
                    "div[data-message-author-role='assistant'] code"
                )
                response_text = await response_area.text_content()

                # Parse the JSON response
                response_json = json.loads(response_text)
                summary = response_json.get("summary", "")

                print(f"Summarized document, id={doc_id}")
                return {
                    "id": doc_id,
                    "summary": summary,
                    "is_summarized": True,
                    "updated_at": datetime.now(),
                }

        except Exception as e:
            print(f"Error summarizing document id={doc_id}, error={str(e)}")
            return {
                "id": doc_id,
                "is_summarized": False,
                "updated_at": datetime.now(),
            }

import marimo

__generated_with = "0.16.5"
app = marimo.App(width="medium")


@app.cell
def _():
    import asyncio
    from datetime import datetime
    from pathlib import Path
    from typing import Dict, List

    import aiofiles
    import marimo as mo
    import polars as pl
    from curl_cffi.requests import AsyncSession, Response
    from selectolax.parser import HTMLParser
    return (
        AsyncSession,
        Dict,
        HTMLParser,
        Path,
        Response,
        aiofiles,
        asyncio,
        datetime,
        mo,
        pl,
    )


@app.cell
def _(datetime, mo):
    year_slider = mo.ui.slider(
        start=1962,
        stop=datetime.now().year,
        value=datetime.now().year,
        label="Select Year",
    )
    year_slider
    return (year_slider,)


@app.cell
def _(Dict, Path, year_slider):
    year = year_slider.value
    PROJECT_ROOT: Path = Path(__file__).resolve().parents[1]
    DATA_DIR: Path = PROJECT_ROOT / "data" / "joradp"
    DOWNLOADS_DIR: Path = DATA_DIR / "downloads"
    BASE_URL: str = "https://www.joradp.dz"
    IMPERSONATE: str = "firefox"
    CONCURRENT_DOWNLOADS: int = 5
    DOWNLOAD_TIMEOUT: int = 30
    CHUNK_SIZE: int = 8192

    MONTH_NUM: Dict[str, str] = {
        "Janvier": "01",
        "Fevrier": "02",
        "Février": "02",
        "Mars": "03",
        "Avril": "04",
        "Mai": "05",
        "Juin": "06",
        "Juillet": "07",
        "Aout": "08",
        "Août": "08",
        "Septembre": "09",
        "Octobre": "10",
        "Novembre": "11",
        "Decembre": "12",
        "Décembre": "12",
    }
    return (
        BASE_URL,
        CHUNK_SIZE,
        CONCURRENT_DOWNLOADS,
        DATA_DIR,
        DOWNLOADS_DIR,
        DOWNLOAD_TIMEOUT,
        MONTH_NUM,
        year,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""# Extract""")
    return


@app.cell
async def _(
    AsyncSession,
    BASE_URL: str,
    DATA_DIR: "Path",
    HTMLParser,
    MONTH_NUM: "Dict[str, str]",
    datetime,
    pl,
    year,
):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    async with AsyncSession(impersonate="firefox") as session:
        response = await session.get(url=f"https://www.joradp.dz/JRN/ZF{year}.htm")
        response.raise_for_status()

        data = []
        if response.status_code == 200:
            parsed_html = HTMLParser(response.text)
            select_nodes = parsed_html.css("select[name='znjo'] > option")
            a_nodes = parsed_html.css("table[border='1'] a")

            if (
                select_nodes
                and a_nodes
                and len(a_nodes) == (len(select_nodes) - 1)
            ):
                # filter document and remove duplicated
                earliest = a_nodes[:5]
                recent = a_nodes[-5:]
                mid_index = (len(a_nodes) - 1) // 2
                mid_range = a_nodes[mid_index : mid_index + 5]
                select_a_nodes = set(earliest + recent + mid_range)

                for a_node in select_a_nodes:
                    doc_number = (
                        a_node.attrs["href"]
                        .strip("javascript:MaxWin('")
                        .strip("'')")
                        .strip()
                    )
                    # the formula to calculate the day of month is 7*(row_index)+(column_index)
                    # get column index
                    tr_node = a_node.parent.parent
                    td_nodes_index = dict(
                        zip(
                            tr_node.css("td"), range(1, len(tr_node.css("td")) + 1)
                        )
                    )
                    td_index = td_nodes_index[a_node.parent]

                    # get row index
                    tbody_node = tr_node.parent
                    tr_nodes_index = dict(
                        zip(
                            tbody_node.css("tr")[1:],  # remove month row
                            range(1, len(tbody_node.css("tr")[1:]) + 1),
                        )
                    )
                    tr_index = tr_nodes_index[tr_node] - 1

                    day = 7 * tr_index + td_index
                    month_str = (
                        tbody_node.css_first("tr")
                        .text(strip=True)
                        .split(" ")[0]
                        .strip()
                    )
                    month = MONTH_NUM[month_str]
                    data.extend(
                        [
                            {
                                "id": f"F{year}{doc_number}",
                                "url": f"{BASE_URL}/FTP/JO-FRANCAIS/{year}/F{year}{doc_number}.pdf",
                                "title": f"Journal N°{int(doc_number)}",
                                "language": "fr",
                                "date": f"{day}-{month}-{year}",
                                "output_path": None,
                                "is_downloaded": False,
                                "is_parsed": False,
                                "is_summarized": False,
                                "created_at": datetime.now(),
                                "updated_at": datetime.now(),
                            },
                            {
                                "id": f"A{year}{doc_number}",
                                "url": f"{BASE_URL}/FTP/JO-ARABE/{year}/A{year}{doc_number}.pdf",
                                "title": f"الجريدة رقم{int(doc_number)}",
                                "language": "ar",
                                "date": f"{day}-{month}-{year}",
                                "output_path": None,
                                "is_downloaded": False,
                                "is_parsed": False,
                                "is_summarized": False,
                                "created_at": datetime.now(),
                                "updated_at": datetime.now(),
                            },
                        ]
                    )
            else:
                raise Exception("HTML structure has changed or is unexpected.")
        else:
            raise Exception(f"Failed to fetch the page: {response.status_code}")

    df = pl.DataFrame(data=data).with_columns(
        date=pl.col("date").str.to_date(format="%d-%m-%Y")
    )

    df.write_ndjson(DATA_DIR / f"joradp_{year}.ndjson")
    df
    return (df,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""# Download Documnets""")
    return


@app.cell
def _(
    AsyncSession,
    CHUNK_SIZE: int,
    Dict,
    Path,
    Response,
    aiofiles,
    asyncio,
    datetime,
):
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
                            chunk_size=CHUNK_SIZE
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
                    return {"id": doc_id, "updated_at": datetime.now()}
            except Exception as e:
                print(f"Error downloading document, error={str(e)}")
                return {"id": doc_id, "updated_at": datetime.now()}
    return (download_single_document,)


@app.cell
async def _(
    AsyncSession,
    CONCURRENT_DOWNLOADS: int,
    DATA_DIR: "Path",
    DOWNLOADS_DIR: "Path",
    DOWNLOAD_TIMEOUT: int,
    asyncio,
    df,
    download_single_document,
    pl,
    year,
):
    year_download_dir = DOWNLOADS_DIR / f"{year}"
    year_download_dir.mkdir(parents=True, exist_ok=True)

    filepath = DATA_DIR / f"joradp_{year}.ndjson"
    if not filepath.exists():
        raise FileNotFoundError(f"File not found: {filepath}")

    df_2 = pl.read_ndjson(filepath)

    to_download = df_2.filter(pl.col("is_downloaded").not_())

    if not to_download.is_empty():
        print(f"Found {len(to_download)} documents to download for year {year}")

        semaphore = asyncio.Semaphore(
            CONCURRENT_DOWNLOADS
        )  # Limit to 5 concurrent downloads
        async with AsyncSession(
            impersonate="firefox", timeout=DOWNLOAD_TIMEOUT
        ) as session_2:
            tasks = [
                asyncio.create_task(
                    download_single_document(
                        session_2,
                        semaphore,
                        row["id"],
                        row["url"],
                        year_download_dir / f"{row['id']}.pdf",
                    )
                )
                for row in to_download.iter_rows(named=True)
            ]

            download_results = await asyncio.gather(*tasks)

        results_df = pl.DataFrame(download_results)

        # Update the original dataframe using the more efficient `update`
        df_2 = df.update(results_df, on="id", how="full")

        df_2.write_ndjson(DATA_DIR / f"joradp_{year}.ndjson")
        successful_downloads = df_2["is_downloaded"].sum()
        print(
            f"Download complete, successful={successful_downloads}, total={to_download.height}"
        )

    df_2
    return (filepath,)


@app.cell
def _():
    from pypdf import PdfReader
    import arabic_reshaper
    from bidi.algorithm import get_display

    reader = PdfReader("data/joradp/downloads/2025/A2025003.pdf")

    page_text = reader.pages[3].extract_text()
    reshaped_text = arabic_reshaper.reshape(page_text)
    bidi_text = get_display(reshaped_text)
    print(bidi_text)
    # print(page_text)
    return


@app.cell
def _(filepath, pl):
    test= pl.read_ndjson(filepath)["text"][1]
    test
    return (test,)


@app.cell
def _(test):
    f"""**Prompt:**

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

    ```

    Summary: [clear, structured summary in French Or Arabic]

    ```

    ---

    📄 **Text to summarize:**

    ```
    {test}
    ```
    """
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

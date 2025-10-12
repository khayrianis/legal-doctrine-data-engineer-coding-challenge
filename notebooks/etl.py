import marimo

__generated_with = "0.16.5"
app = marimo.App(width="medium")


@app.cell
def _():
    from datetime import datetime
    from pathlib import Path

    import duckdb
    import marimo as mo
    import polars as pl
    import polars_hash as plh

    _ = pl.Config.set_fmt_str_lengths(1000)
    return Path, datetime, duckdb, mo, pl, plh


@app.cell
def _(Path):
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
    DATA_DIR = PROJECT_ROOT / "data"
    RAW_DIR = DATA_DIR / "raw"
    NORMALIZED_DIR = DATA_DIR / "normalized"
    REPORTS_DIR = NORMALIZED_DIR
    return NORMALIZED_DIR, RAW_DIR, REPORTS_DIR


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""# ETL Script (Python)""")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Extract""")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""### Legal Docs""")
    return


@app.cell
def _(RAW_DIR, pl):
    raw_legal_docs = pl.read_ndjson(RAW_DIR / "legal_docs.jsonl")
    raw_legal_docs
    return (raw_legal_docs,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""### Manifest Table""")
    return


@app.cell
def _(RAW_DIR, pl):
    manifest_table = pl.read_csv(RAW_DIR / "manifest.csv")
    manifest_table
    return (manifest_table,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Transform""")
    return


@app.cell
def _(pl, plh, raw_legal_docs):
    act_number_regex = r"\b(20\d{2}-\d{1,3})\b"

    normalized_acts = raw_legal_docs.with_columns(
        publication_date=pl.coalesce(
            pl.col("publication_date").str.to_date(format="%d %B %Y", strict=False),
            pl.col("publication_date").str.to_date(format="%B %d, %Y", strict=False),
            pl.col("publication_date").str.to_date(format="%Y-%m-%d", strict=False),
            pl.col("publication_date").str.to_date(format="%d-%m-%Y", strict=False),
            pl.col("publication_date").str.to_date(format="%d/%m/%Y", strict=False),
        ),  # Date normalization (handling multiple formats)
        language=pl.col("language")
        .str.to_lowercase()
        .str.strip_chars()
        .str.slice(0, 2),  # Language normalization
        act_number=pl.when(pl.col("act_number").is_null())
        .then(
            pl.coalesce(
                pl.col("title").str.extract(act_number_regex, 1),
                pl.col("raw_text").str.extract(act_number_regex, 1),
            )
        )
        .otherwise("act_number"),  # Act number extraction
        sha256=plh.col("raw_text").chash.sha2_256(),  # SHA256 hash of raw_text
    )

    # Article parsing

    normalized_acts = (
        normalized_acts.with_columns(
            start=pl.col("raw_text")
            .str.replace_all("\n", "", literal=True)
            .str.find_many(pl.col("raw_text").str.extract_all(r"Article\s+\d+"))
            .cast(pl.List(pl.Int64))
            .list.eval((pl.element() - 1).clip(0)),  # polars related find index
        )
        .explode("start")
        .with_columns(end=pl.col("start").shift(-1).over("id"))
        .with_columns(
            text=pl.when(
                (
                    pl.col("raw_text")
                    .str.slice(pl.col("start"), pl.col("end"))
                    .str.extract(r"Article\s+(\d+)")
                    .str.strip_chars()
                    .str.len_chars()
                    > 0
                )
                & (
                    pl.col("raw_text")
                    .str.slice(pl.col("start"), pl.col("end"))
                    .str.replace(r"Article\s+\d+\s*", "")
                    .str.strip_chars()
                    .str.len_chars()
                    > 0
                )
            )
            .then(
                pl.col("raw_text")
                .str.slice(pl.col("start"), pl.col("end"))
                .str.replace(r"Article\s+\d+\s*", "")
                .str.strip_chars()
            )
            .otherwise(None),
            number=pl.when(
                pl.col("raw_text")
                .str.slice(pl.col("start"), pl.col("end"))
                .str.extract(r"Article\s+(\d+)")
                .str.strip_chars()
                .str.len_chars()
                > 0
            )
            .then(
                pl.col("raw_text")
                .str.slice(pl.col("start"), pl.col("end"))
                .str.extract(r"Article\s+(\d+)")
            )
            .otherwise(None),
        )
        .drop("start", "end")
        .with_columns(
            articles=pl.when(
                pl.col("number").is_not_null() & pl.col("text").is_not_null()
            )
            .then(pl.struct(number=pl.col("number"), text=pl.col("text")))
            .otherwise(None)
        )
        .group_by("id")
        .agg(pl.all().exclude("text", "number", "articles").first(), "articles")
        .with_columns(
            articles=pl.when(pl.col("articles").list.get(0).is_null())
            .then(None)
            .otherwise("articles")
        )
    )

    normalized_acts
    return (normalized_acts,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Load""")
    return


@app.cell
def _(NORMALIZED_DIR, normalized_acts):
    # Ensure the directory exists
    NORMALIZED_DIR.mkdir(parents=True, exist_ok=True)
    normalized_acts_output_path = NORMALIZED_DIR / "acts.jsonl"

    # Select and reorder columns to match the target schema
    # Note: created_at is ignored as per instructions
    final_df = normalized_acts.select(
        "id",
        "publication_date",
        "country",
        "language",
        "act_number",
        "title",
        "articles",
        "sha256",
        "source_format",
    )

    # Write to JSON Lines file
    final_df.write_ndjson(normalized_acts_output_path)

    {"output_path": str(normalized_acts_output_path), "num_records": len(final_df)}
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""# Report""")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Documents Number By Country and Languages""")
    return


@app.cell
def _(mo, normalized_acts, pl):
    documents_number_lines = []
    # 1. Documents by Country
    country_stats = (
        normalized_acts.group_by("country").agg(pl.len().alias("count")).sort("country")
    )
    with pl.Config(
        tbl_formatting="MARKDOWN",
        tbl_hide_column_data_types=True,
        tbl_hide_dataframe_shape=True,
    ):
        documents_number_lines.extend(
            ["## 1. Distribution by Country", "", str(country_stats), ""]
        )

    # 2. Documents by Normalized Language

    language_stats = (
        normalized_acts.group_by("language")
        .agg(pl.len().alias("count"))
        .sort("language")
    )
    with pl.Config(
        tbl_formatting="MARKDOWN",
        tbl_hide_column_data_types=True,
        tbl_hide_dataframe_shape=True,
    ):
        documents_number_lines.extend(
            [
                "## 2. Distribution by Normalized Language",
                "",
                str(language_stats),
                "",
            ]
        )

    # 3. Documents by Country and Language (cross-tabulation)

    country_language_stats = (
        normalized_acts.group_by("country", "language")
        .agg(pl.len().alias("count"))
        .sort("country", "language")
    )
    with pl.Config(
        tbl_formatting="MARKDOWN",
        tbl_hide_column_data_types=True,
        tbl_hide_dataframe_shape=True,
    ):
        documents_number_lines.extend(
            [
                "## 3. Distribution by Country and Language",
                "",
                str(country_language_stats),
                "",
            ]
        )

    mo.md("\n".join(documents_number_lines).replace("#", "###"))
    return (documents_number_lines,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Missing Act Number Count""")
    return


@app.cell
def _(mo, normalized_acts, pl):
    # 4. Missing act_number
    missing_act_number_lines = []

    missing_act_number = normalized_acts.filter(pl.col("act_number").is_null()).height

    missing_act_number_lines.extend(
        [
            "## 4. Missing Act Numbers",
            f"**Total documents with missing act_number:** {missing_act_number} out of {normalized_acts.height}",
            "",
        ]
    )

    mo.md("\n".join(missing_act_number_lines).replace("#", "###"))
    return missing_act_number, missing_act_number_lines


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Anomalities""")
    return


@app.cell
def _(datetime, manifest_table, mo, normalized_acts, pl):
    # 5. Anomalies Detection
    anomality_lines = []
    anomality_lines.extend(["## 5. Detected Anomalies", ""])

    anomalies_found = False

    with pl.Config(
        tbl_formatting="MARKDOWN",
        tbl_hide_column_data_types=True,
        tbl_hide_dataframe_shape=True,
    ):
        # 5a. Check for duplicate IDs
        duplicate_ids = (
            normalized_acts.group_by("id")
            .agg(pl.len().alias("Occurrences"))
            .filter(pl.col("Occurrences") > 1)
        )

        if not duplicate_ids.is_empty():
            anomalies_found = True
            anomality_lines.extend(
                ["### ⚠️ Duplicate Document IDs", "", str(duplicate_ids), ""]
            )

        # 5b. Check for duplicate SHA256 hashes (same content)
        duplicate_hashes = (
            normalized_acts.group_by("sha256")
            .agg(pl.len().alias("Count"), pl.col("id").alias("Document IDs"))
            .filter(pl.col("Count") > 1)
        )

        if not duplicate_hashes.is_empty():
            anomalies_found = True
            anomality_lines.extend(
                [
                    "### ⚠️ Duplicate Content (Same SHA256)",
                    "",
                    str(duplicate_hashes),
                    "",
                ]
            )

        # 5c. Check for future dates or very old dates
        future_dates = normalized_acts.filter(
            pl.col("publication_date") > pl.lit(datetime.now().date())
        )
        old_dates = normalized_acts.filter(pl.col("publication_date").dt.year() < 2020)

        if not future_dates.is_empty():
            anomalies_found = True
            anomality_lines.extend(
                [
                    "### ⚠️ Future Publication Dates",
                    "",
                    str(
                        future_dates.select(
                            pl.col("id").alias("ID"),
                            pl.col("country").alias("Country"),
                            pl.col("publication_date").alias("Publication Date"),
                        )
                    ),
                    "",
                ]
            )

        if not old_dates.is_empty():
            anomalies_found = True
            anomality_lines.extend(
                [
                    "### ⚠️ Unusually Old Publication Dates (before 2020)",
                    "",
                    str(
                        old_dates.select(
                            pl.col("id").alias("ID"),
                            pl.col("country").alias("Country"),
                            pl.col("publication_date").alias("Publication Date"),
                        )
                    ),
                    "",
                ]
            )

        # 5d. Check for language mismatches with manifest
        language_mismatches = (
            normalized_acts.select("id", "country", "language")
            .join(
                manifest_table.select("doc_id", "expected_language"),
                left_on="id",
                right_on="doc_id",
                how="left",
            )
            .filter(
                pl.col("expected_language").is_not_null()
                & (pl.col("language") != pl.col("expected_language"))
            )
        )

        if not language_mismatches.is_empty():
            anomalies_found = True
            anomality_lines.extend(
                [
                    "### ⚠️ Language Mismatches (vs. Manifest)",
                    "",
                    str(
                        language_mismatches.select(
                            pl.col("id").alias("ID"),
                            pl.col("country").alias("Country"),
                            pl.col("language").alias("Actual Language"),
                            pl.col("expected_language").alias("Expected Language"),
                        )
                    ),
                    "",
                ]
            )

    # 5e. Check for potential OCR artifacts
    ocr_artifacts_number = normalized_acts.filter(
        pl.col("source_format") == "pdf_scan"
    ).height

    if ocr_artifacts_number:
        anomalies_found = True
        anomality_lines.extend(
            [
                "### ⚠️ Potential OCR Artifacts",
                "",
                f"**Total documents with OCR Artifacts:** {ocr_artifacts_number} out of {normalized_acts.height}"
                "",
            ]
        )

    if not anomalies_found:
        anomality_lines.extend(["✅ No significant anomalies detected.", ""])

    mo.md("\n".join(anomality_lines).replace("#", "###"))
    return anomalies_found, anomality_lines


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Save Data Quality Report""")
    return


@app.cell
def _(
    REPORTS_DIR,
    anomalies_found,
    anomality_lines,
    datetime,
    documents_number_lines,
    missing_act_number,
    missing_act_number_lines,
    normalized_acts,
    pl,
):
    report_lines = [
        "# Data Quality Report - Normalized Legal Acts",
        "",
        f"**Report Generated:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        f"**Total Documents:** {normalized_acts.height}",
        "",
        *documents_number_lines,
        *missing_act_number_lines,
        *anomality_lines,
        "## 6. Summary Statistics",
        "",
        f"- **Total Documents:** {normalized_acts.height}",
        f"- **Unique Countries:** {normalized_acts['country'].n_unique()}",
        f"- **Unique Languages:** {normalized_acts['language'].n_unique()}",
        f"- **Documents with act_number:** {normalized_acts.height - missing_act_number}",
        f"- **Documents missing act_number:** {missing_act_number}",
        f"- **Average articles per document:** {normalized_acts.select(pl.col('articles').list.len().mean()).item():.1f}",
        "",
    ]

    report_text = "\n".join(report_lines)

    # Write report to file
    report_output_path = REPORTS_DIR / "data_quality_report.md"
    report_output_path.parent.mkdir(parents=True, exist_ok=True)
    report_output_path.write_text(report_text, encoding="utf-8")

    {
        "output_path": str(report_output_path),
        "total_documents": len(normalized_acts),
        "missing_act_numbers": missing_act_number,
        "anomalies_detected": anomalies_found,
    }
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""# SQL Section""")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## DuckDB Setup""")
    return


@app.cell
def _(RAW_DIR, duckdb):
    duckdb_conn = duckdb.connect("requests_log.db")
    duckdb_conn.execute(
        f"CREATE OR REPLACE TABLE requests_log AS SELECT *  FROM read_csv_auto('{RAW_DIR / 'requests_log.csv'}');"
    )
    duckdb_conn.execute("SELECT * FROM requests_log LIMIT 5").pl()
    return (duckdb_conn,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Normalized request_log Table""")
    return


@app.cell
def _(duckdb_conn):
    # create a normalized_request_log table that has normalized timesstamps
    duckdb_conn.execute(
        """CREATE OR REPLACE TABLE normalized_request_log AS (
        SELECT
            * EXCLUDE (timestamp),
            coalesce(
                try_strptime(timestamp, '%Y-%m-%d %H:%M:%S'),
                try_strptime(timestamp, '%Y-%m-%dT%H:%M:%S'),
                try_strptime(timestamp, '%a, %d %b %Y %H:%M:%S GMT'),
                try_strptime(timestamp, '%d/%m/%Y %H:%M')
            ) AS timestamp
        FROM
            requests_log
        )"""
    )
    duckdb_conn.execute("SELECT * FROM normalized_request_log LIMIT 5").pl()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Unique Successful Requests Per Country On 2024-06-01""")
    return


@app.cell
def _(duckdb_conn, mo, normalized_request_log):
    _df = mo.sql(
        f"""

        -- Always check engine is DuckDB (duckdb_conn)
        SELECT
            request_id,
            country
        FROM
            normalized_request_log
        WHERE
            status = '200'
            AND DATE(timestamp AT TIME ZONE 'UTC') = DATE '2024-06-01'
        GROUP BY
            country,
            request_id
        ORDER BY
            country ASC
        """,  # noqa: F541
        engine=duckdb_conn,
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Top 3 Countries By Total bytes_downloaded""")
    return


@app.cell
def _(duckdb_conn, mo, normalized_request_log):
    _df = mo.sql(
        f"""
        -- Always check engine is DuckDB (duckdb_conn)
        SELECT
            country,
            SUM(COALESCE(bytes_downloaded, 0)) AS total_bytes
        FROM
            normalized_request_log
        GROUP BY
            country
        ORDER BY
            total_bytes DESC
        LIMIT
            3;
        """,  # noqa: F541
        engine=duckdb_conn,
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""## Suspected Duplicate Request Ids""")
    return


@app.cell
def _(duckdb_conn, mo, normalized_request_log):
    _df = mo.sql(
        f"""
        -- Always check engine is DuckDB (duckdb_conn)
        SELECT
            request_id,
            COUNT(*) AS occurrences,
            ARRAY_AGG(DISTINCT country) AS countries,
            ARRAY_AGG(DISTINCT timestamp) AS timestamps
        FROM
            normalized_request_log
        GROUP BY
            request_id
        HAVING
            COUNT(*) > 1;
        """,  # noqa: F541
        engine=duckdb_conn,
    )
    return


if __name__ == "__main__":
    app.run()

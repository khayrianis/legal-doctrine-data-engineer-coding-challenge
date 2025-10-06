from pathlib import Path

import dagster as dg
import polars as pl
import polars_hash as plh

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
NORMALIZED_DIR = DATA_DIR / "normalized"
REPORTS_DIR = NORMALIZED_DIR


@dg.asset(
    group_name="raw",
    description="Raw legal documents ingested from JSONL.",
    io_manager_key="polars_parquet_io_manager",
)
def raw_legal_docs() -> pl.DataFrame:
    path = RAW_DIR / "legal_docs.jsonl"
    df = pl.read_ndjson(path)
    return df


@dg.asset_check(
    asset=raw_legal_docs,
    description="Check that required fields for normalization are present and non-null (except act_number)",
    blocking=True,
)
def check_required_fields(raw_legal_docs: pl.DataFrame) -> dg.AssetCheckResult:
    """
    Validates that raw_legal_docs contains all required fields for normalized_acts.
    Required fields (must be non-null): id, publication_date, language, title, raw_text
    Optional fields (can be null): act_number
    """
    required_fields = ["id", "publication_date", "language", "title", "raw_text"]

    # Check if required columns exist
    missing_columns = [
        col for col in required_fields if col not in raw_legal_docs.columns
    ]
    if missing_columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"missing_columns": missing_columns}
        )

    # Check for null values in required fields
    null_counts = {}
    for col in required_fields:
        null_count = raw_legal_docs[col].null_count()
        if null_count > 0:
            null_counts[col] = null_count

    if null_counts:
        total_rows = len(raw_legal_docs)
        null_details = ", ".join(
            [f"{col}: {count}/{total_rows}" for col, count in null_counts.items()]
        )
        return dg.AssetCheckResult(
            passed=False, metadata={"null_details": null_details}
        )

    # All checks passed
    return dg.AssetCheckResult(passed=True)


@dg.asset(
    group_name="raw",
    description="Manifest metadata describing expected languages per document.",
    io_manager_key="polars_parquet_io_manager",
)
def manifest_table() -> pl.DataFrame:
    path = RAW_DIR / "manifest.csv"
    df = pl.read_csv(path)
    return df


@dg.asset(
    group_name="normalized",
    description="Normalized legal acts written to JSON Lines.",
    io_manager_key="polars_parquet_io_manager",
)
def normalized_acts(raw_legal_docs: pl.DataFrame) -> pl.DataFrame:
    """
    Normalizes raw legal documents according to the specified business rules.
    - Normalizes publication dates to ISO YYYY-MM-DD.
    - Standardizes language codes to 'fr', 'ar', or 'en'.
    - Extracts act numbers from title or text.
    - Parses articles from raw text.
    - Computes SHA256 hash of the raw text.
    """

    act_number_regex = r"\b(20\d{2}-\d{1,3})\b"

    df = (
        raw_legal_docs.with_columns(
            publication_date=pl.coalesce(
                pl.col("publication_date").str.to_date(format="%d %B %Y", strict=False),
                pl.col("publication_date").str.to_date(
                    format="%B %d, %Y", strict=False
                ),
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
            .otherwise(pl.col("act_number")),  # Act number extraction
            sha256=plh.col("raw_text").chash.sha2_256(),  # SHA256 hash of raw_text
            # Article parsing
            text=pl.col("raw_text")
            .str.replace_all(r"Article\s+\d+\s*", "*_*")
            .str.split("*_*")
            .list.eval(pl.element().filter(pl.element().str.len_chars() != 0)),
            number=pl.col("raw_text")
            .str.extract_all(r"Article\s+(\d+)")
            .list.eval(pl.element().str.extract(r"(\d+)", 1)),
        )
        .explode("text", "number")
        .with_columns(articles=pl.struct(number=pl.col("number"), text=pl.col("text")))
        .group_by("id")
        .agg(pl.all().exclude("text", "number", "articles").first(), "articles")
    )

    return df


@dg.asset_check(
    asset=normalized_acts,
    description="Check that all required fields from schema are present and non-null",
    blocking=True,
)
def check_normalized_required_fields(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that normalized_acts contains all required fields per the JSON schema.
    Required fields: id, country, publication_date, language, act_type, title, articles, source_format, sha256
    """
    required_fields = [
        "id",
        "country",
        "publication_date",
        "language",
        "act_type",
        "title",
        "articles",
        "source_format",
        "sha256",
    ]

    # Check if required columns exist
    missing_columns = [
        col for col in required_fields if col not in normalized_acts.columns
    ]
    if missing_columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"missing_columns": ", ".join(missing_columns)}
        )

    # Check for null values in required fields
    null_counts = {}
    for col in required_fields:
        null_count = normalized_acts[col].null_count()
        if null_count > 0:
            null_counts[col] = null_count

    if null_counts:
        total_rows = len(normalized_acts)
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "null_counts": {
                    col: f"{count}/{total_rows}" for col, count in null_counts.items()
                },
                "total_rows": total_rows,
            },
        )

    return dg.AssetCheckResult(
        passed=True, metadata={"total_records": len(normalized_acts)}
    )


@dg.asset_check(
    asset=normalized_acts,
    description="Check that language values conform to schema enum [fr, ar, en]",
    blocking=True,
)
def check_normalized_language_enum(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that language field only contains allowed values: 'fr', 'ar', 'en'
    """
    if "language" not in normalized_acts.columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"error": "language column not found"}
        )

    allowed_languages = {"fr", "ar", "en"}
    unique_languages = set(normalized_acts["language"].unique().to_list())
    invalid_languages = unique_languages - allowed_languages

    if invalid_languages:
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "invalid_languages": list(invalid_languages),
                "allowed_languages": list(allowed_languages),
            },
        )

    return dg.AssetCheckResult(
        passed=True, metadata={"languages_found": list(unique_languages)}
    )


@dg.asset_check(
    asset=normalized_acts,
    description="Check that source_format values conform to schema enum [pdf_text, pdf_scan, html]",
    blocking=True,
)
def check_normalized_source_format_enum(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that source_format field only contains allowed values: 'pdf_text', 'pdf_scan', 'html'
    """
    if "source_format" not in normalized_acts.columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"error": "source_format column not found"}
        )

    allowed_formats = {"pdf_text", "pdf_scan", "html"}
    unique_formats = set(normalized_acts["source_format"].unique().to_list())
    invalid_formats = unique_formats - allowed_formats

    if invalid_formats:
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "invalid_formats": list(invalid_formats),
                "allowed_formats": list(allowed_formats),
            },
        )

    return dg.AssetCheckResult(
        passed=True, metadata={"formats_found": list(unique_formats)}
    )


@dg.asset_check(
    asset=normalized_acts,
    description="Check that publication_date is in ISO date format (YYYY-MM-DD)",
    blocking=True,
)
def check_normalized_publication_date_format(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that publication_date is a proper date type and can be formatted as ISO date.
    """
    if "publication_date" not in normalized_acts.columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"error": "publication_date column not found"}
        )

    # Check if it's a date type
    if normalized_acts["publication_date"].dtype != pl.Date:
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "error": "publication_date is not Date type",
                "actual_type": str(normalized_acts["publication_date"].dtype),
            },
        )

    # Check for null dates (already covered by required fields check, but double-check)
    null_count = normalized_acts["publication_date"].null_count()
    if null_count > 0:
        return dg.AssetCheckResult(
            passed=False,
            metadata={"null_dates": f"{null_count}/{len(normalized_acts)}"},
        )

    return dg.AssetCheckResult(passed=True)


@dg.asset_check(
    asset=normalized_acts,
    description="Check that articles is a non-empty array with required number and text fields",
    blocking=True,
)
def check_normalized_articles_structure(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that articles field is an array of objects with 'number' and 'text' properties.
    """
    if "articles" not in normalized_acts.columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"error": "articles column not found"}
        )

    # Check if articles is a List type
    if not isinstance(normalized_acts["articles"].dtype, pl.List):
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "error": "articles is not a List type",
                "actual_type": str(normalized_acts["articles"].dtype),
            },
        )

    # Check if the list contains structs with 'number' and 'text' fields
    inner_type = normalized_acts["articles"].dtype.inner
    if not isinstance(inner_type, pl.Struct):
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "error": "articles list does not contain Struct type",
                "actual_inner_type": str(inner_type),
            },
        )

    # Check struct fields
    struct_fields = set(inner_type.fields)
    required_article_fields = {
        pl.Field("number", pl.String),
        pl.Field("text", pl.String),
    }
    missing_fields = required_article_fields - struct_fields
    if missing_fields:
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "missing_article_fields": str(missing_fields),
                "found_fields": str(struct_fields),
            },
        )

    # Check for empty articles arrays
    empty_articles_count = normalized_acts.filter(
        pl.col("articles").list.len() == 0
    ).height

    if empty_articles_count > 0:
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "empty_articles_count": f"{empty_articles_count}/{len(normalized_acts)}",
                "error": "Some documents have empty articles arrays",
            },
        )

    return dg.AssetCheckResult(
        passed=True, metadata={"total_documents_with_articles": len(normalized_acts)}
    )


@dg.asset_check(
    asset=normalized_acts,
    description="Check that sha256 hashes are valid (64 hex characters)",
    blocking=True,
)
def check_normalized_sha256_format(
    normalized_acts: pl.DataFrame,
) -> dg.AssetCheckResult:
    """
    Validates that sha256 field contains valid SHA256 hashes (64 hexadecimal characters).
    """
    if "sha256" not in normalized_acts.columns:
        return dg.AssetCheckResult(
            passed=False, metadata={"error": "sha256 column not found"}
        )

    # SHA256 hashes should be 64 hexadecimal characters
    invalid_hashes = normalized_acts.filter(
        ~pl.col("sha256").str.contains(r"^[a-f0-9]{64}$")
    )

    if invalid_hashes.height > 0:
        sample_invalid = invalid_hashes.select("id", "sha256").head(5).to_dicts()
        return dg.AssetCheckResult(
            passed=False,
            metadata={
                "invalid_hash_count": f"{invalid_hashes.height}/{len(normalized_acts)}",
                "sample_invalid": sample_invalid,
            },
        )

    return dg.AssetCheckResult(passed=True)


@dg.asset(
    group_name="normalized",
    description="Exports normalized legal acts to JSONL file format.",
)
def acts_jsonl(
    context: dg.AssetExecutionContext, normalized_acts: pl.DataFrame
) -> None:
    """
    Exports the normalized_acts DataFrame to a JSONL file.
    Converts date fields to ISO string format for JSON compatibility.
    """
    # Create normalized directory if it doesn't exist
    NORMALIZED_DIR.mkdir(parents=True, exist_ok=True)
    output_path = NORMALIZED_DIR / "acts.jsonl"

    # Convert publication_date to string format for JSON serialization
    df = normalized_acts.select(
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
    df.write_ndjson(output_path)

    context.log.info(
        f"Successfully wrote {len(normalized_acts)} records to {output_path}"
    )
    context.add_output_metadata(
        {
            "output_path": str(output_path),
            "num_records": len(normalized_acts),
            "file_size_bytes": output_path.stat().st_size,
        }
    )


# @dg.asset(
#     group_name="reporting",
#     description="Markdown data quality report summarizing normalized acts.",
# )
# def data_quality_report(
#     context: dg.AssetExecutionContext,
#     normalized_acts: List[NormalizedAct],
#     manifest_table: pl.DataFrame,
# ) -> str:
#     summary = summarize_quality(normalized_acts, manifest_table)
#     report = quality_report_markdown(summary)
#     output_path = REPORTS_DIR / "data_quality.md"
#     output_path.parent.mkdir(parents=True, exist_ok=True)
#     output_path.write_text(report, encoding="utf-8")
#     context.add_output_metadata({"output_path": str(output_path)})
#     return report


# SQL_REASONING = """# SQL Reasoning for requests_log

# ```sql
# -- a) Unique successful requests per country on 2024-06-01
# SELECT country, COUNT(DISTINCT request_id) AS unique_requests
# FROM requests_log
# WHERE status = '200'
#   AND DATE(ts AT TIME ZONE 'UTC') = DATE '2024-06-01'
# GROUP BY country;
# ```

# ```sql
# -- b) Top 3 countries by total bytes_downloaded (null treated as 0)
# SELECT country, SUM(COALESCE(bytes_downloaded, 0)) AS total_bytes
# FROM requests_log
# GROUP BY country
# ORDER BY total_bytes DESC
# LIMIT 3;
# ```

# ```sql
# -- c) Suspected duplicate request_ids
# SELECT request_id, COUNT(*) AS occurrences,
# 	   ARRAY_AGG(DISTINCT country) AS countries,
# 	   ARRAY_AGG(ts ORDER BY ts) AS timestamps
# FROM requests_log
# GROUP BY request_id
# HAVING COUNT(*) > 1;
# ```
# """


# @dg.asset(
#     group_name="reporting",
#     description="SQL reasoning deliverable for the requests_log table.",
# )
# def requests_log_sql(context: dg.AssetExecutionContext) -> str:
#     output_path = REPORTS_DIR / "sql_requests_log.md"
#     output_path.parent.mkdir(parents=True, exist_ok=True)
#     output_path.write_text(SQL_REASONING, encoding="utf-8")
#     context.add_output_metadata({"output_path": str(output_path)})
#     return SQL_REASONING

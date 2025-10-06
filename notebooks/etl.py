import marimo

__generated_with = "0.16.5"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path

    import marimo as mo
    import polars as pl
    import polars_hash as plh

    pl.Config.set_fmt_str_lengths(1000)
    return Path, mo, pl, plh


@app.cell
def _(Path):
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
    DATA_DIR = PROJECT_ROOT / "data"
    RAW_DIR = DATA_DIR / "raw"
    NORMALIZED_DIR = DATA_DIR / "normalized"
    REPORTS_DIR = NORMALIZED_DIR
    return NORMALIZED_DIR, RAW_DIR


@app.cell
def _(mo):
    mo.md(r"""# ETL script (Python) """)
    return


@app.cell
def _(mo):
    mo.md(r"""## Extract""")
    return


@app.cell
def _(mo):
    mo.md(r"""### Legal Docs""")
    return


@app.cell
def _(RAW_DIR, pl):
    raw_legal_docs = pl.read_ndjson(RAW_DIR / "legal_docs.jsonl")
    raw_legal_docs
    return (raw_legal_docs,)


@app.cell
def _(mo):
    mo.md(r"""### Manifest Table""")
    return


@app.cell
def _(RAW_DIR, pl):
    manifest_table = pl.read_csv(RAW_DIR / "manifest.csv")
    manifest_table
    return


@app.cell
def _(mo):
    mo.md(r"""## Transform""")
    return


@app.cell
def _(pl, plh, raw_legal_docs):
    act_number_regex = r"\b(20\d{2}-\d{1,3})\b"

    normalized_acts = (
        raw_legal_docs.with_columns(
            publication_date=pl.coalesce(
                pl.col("publication_date").str.to_date(
                    format="%d %B %Y", strict=False
                ),
                pl.col("publication_date").str.to_date(
                    format="%B %d, %Y", strict=False
                ),
                pl.col("publication_date").str.to_date(
                    format="%Y-%m-%d", strict=False
                ),
                pl.col("publication_date").str.to_date(
                    format="%d-%m-%Y", strict=False
                ),
                pl.col("publication_date").str.to_date(
                    format="%d/%m/%Y", strict=False
                ),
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
            # Article parsing
            text=pl.col("raw_text")
            .str.replace_all(r"Article\s+\d+\s*", "*_*")
            .str.split("*_*")
            .list.eval(pl.element().filter(pl.element().str.len_chars() != 0)),
            number=pl.col("raw_text")
            .str.extract_all(r"Article\s+(\d+)")
            .list.eval(pl.element().str.extract(r"(\d+)", 1))
            .cast(pl.List(pl.Int8)),
        )
        .explode("text", "number")
        .with_columns(articles=pl.struct("text", "number"))
        .group_by("id")
        .agg(pl.all().exclude("text", "number", "articles").first(), "articles")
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
    output_path = NORMALIZED_DIR / "acts.jsonl"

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
    final_df.write_ndjson(output_path)

    {"output_path": str(output_path), "num_records": len(final_df)}
    return


if __name__ == "__main__":
    app.run()

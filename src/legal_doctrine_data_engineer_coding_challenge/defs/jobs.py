import dagster as dg

from .assets import (
    manifest_table,
    normalized_acts,
    acts_jsonl,
    raw_legal_docs,
)


etl_pipeline_selection = dg.AssetSelection.assets(
    raw_legal_docs, manifest_table, normalized_acts, acts_jsonl
)

# Job that runs the full ETL pipeline
etl_job = dg.define_asset_job(
    name="etl_job",
    description="Complete ETL pipeline: ingest raw data, normalize, validate, and export to JSONL",
    selection=etl_pipeline_selection,
)


# Job that runs only the normalization and export (assumes raw data exists)
normalize_and_export_job = dg.define_asset_job(
    name="normalize_and_export_job",
    description="Normalize raw legal documents and export to JSONL (requires existing raw data)",
    selection=dg.AssetSelection.assets(normalized_acts, acts_jsonl),
)


@dg.definitions
def jobs():
    """
    Register all jobs with Dagster.
    """
    return dg.Definitions(jobs=[etl_job, normalize_and_export_job])

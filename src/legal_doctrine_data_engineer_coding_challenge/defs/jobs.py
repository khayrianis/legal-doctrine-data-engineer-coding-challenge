import dagster as dg

from .assets import (
    manifest_table,
    normalized_acts,
    acts_jsonl,
    raw_legal_docs,
    data_quality_report,
    requests_log_sql,
)


# Job that runs the full ETL pipeline
etl_report_job = dg.define_asset_job(
    name="etl_report_job",
    description="Run the full ETL pipeline and generate reports",
    selection=dg.AssetSelection.assets(
        raw_legal_docs,
        manifest_table,
        normalized_acts,
        acts_jsonl,
        data_quality_report,
        requests_log_sql,
    ),
)


@dg.definitions
def jobs():
    """
    Register all jobs with Dagster.
    """
    return dg.Definitions(jobs=[etl_report_job])

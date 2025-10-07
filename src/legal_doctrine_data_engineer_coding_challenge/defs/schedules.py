import dagster as dg

from .jobs import etl_report_job


# Hourly normalization schedule - runs normalization every hour
hourly_normalization_schedule = dg.ScheduleDefinition(
    name="hourly_normalization_schedule",
    job=etl_report_job,
    cron_schedule="0 * * * *",  # Every hour at minute 0
    description="Runs the ETL report job every hour to generate updated reports from normalized legal documents.",
)


@dg.definitions
def schedules():
    """
    Register all schedules with Dagster.
    Note: Schedules are turned off by default. Enable them in the Dagster UI.
    """
    return dg.Definitions(schedules=[hourly_normalization_schedule])

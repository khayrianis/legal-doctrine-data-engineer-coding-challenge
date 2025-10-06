import dagster as dg

from .jobs import etl_job, normalize_and_export_job


# Daily ETL schedule - runs the full pipeline every day at 2 AM
daily_etl_schedule = dg.ScheduleDefinition(
    name="daily_etl_schedule",
    job=etl_job,
    cron_schedule="0 2 * * *",  # 2 AM every day
    description="Runs the full ETL pipeline daily at 2 AM",
)


# Hourly normalization schedule - runs normalization every hour
hourly_normalization_schedule = dg.ScheduleDefinition(
    name="hourly_normalization_schedule",
    job=normalize_and_export_job,
    cron_schedule="0 * * * *",  # Every hour at minute 0
    description="Runs normalization and export every hour",
)


@dg.definitions
def schedules():
    """
    Register all schedules with Dagster.
    Note: Schedules are turned off by default. Enable them in the Dagster UI.
    """
    return dg.Definitions(
        schedules=[
            daily_etl_schedule,
            # hourly_normalization_schedule,  # Commented out - uncomment if needed
        ]
    )

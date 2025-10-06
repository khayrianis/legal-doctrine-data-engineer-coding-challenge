from dagster_polars import PolarsParquetIOManager

import dagster as dg


@dg.definitions
def resources():
    return dg.Definitions(
        resources={"polars_parquet_io_manager": PolarsParquetIOManager()}
    )

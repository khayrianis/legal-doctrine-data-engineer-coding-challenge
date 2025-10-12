[← Back to README](../../README.md)
    
# SQL Reasoning for requests_log (DuckDB)

We run these analytics with DuckDB, so this section uses DuckDB-specific syntax
that may not work unchanged in other databases.

```
-- create a normalized_request_log table that has normalized timestamps
CREATE OR REPLACE TABLE normalized_request_log AS (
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
)
```

```
-- a) Unique successful requests per country on 2024-06-01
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
```

```
-- b) Top 3 countries by total bytes_downloaded (treat NULL as 0)
SELECT country,
    SUM(COALESCE(bytes_downloaded, 0)) AS total_bytes
FROM normalized_request_log
GROUP BY country
ORDER BY total_bytes DESC
LIMIT 3;
```

```
-- c) Suspected duplicate request_ids (DuckDB list helpers)
SELECT request_id, COUNT(*) AS occurrences,
    ARRAY_AGG(DISTINCT country) AS countries,
    ARRAY_AGG(DISTINCT timestamp) AS timestamps
FROM normalized_request_log
GROUP BY request_id
HAVING COUNT(*) > 1;
```

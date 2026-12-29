# Reading archives

Archives are ordinary Parquet or JSON lines files. This page shows how to query them with
DuckDB, Athena and BigQuery.

The DuckDB queries were run with DuckDB 2.0 on files that tp-archiver wrote, from a job whose
first run failed at the delete. **The Athena and BigQuery statements have not been run.** They
follow the same steps, so check their results on a small job first.

## What is in a job's folder

| File | Content |
|---|---|
| `<job>/chunk-00000000.parquet` (or `.jsonl`, `.jsonl.gz`) | The rows of one chunk |
| `<job>/chunk-00000000.manifest.json` | Its row count, size, checksum, and first and last key |
| `<job>/state.json` | The job's checkpoint. Do not edit or delete it. |

Only the chunk files hold rows, so a query must leave out the `.json` files. A missing chunk
number is normal after a failed run.

## Remove duplicates first

A run that fails can archive a chunk without deleting its rows. The next run then archives
them again, and a row that was edited in between has a different content in each file.

**Keep the row from the file with the highest number.** It is the latest version. File names
sort in that order. `SELECT DISTINCT` is not enough, because it keeps both versions of an edited
row.

This assumes that a key is never used again for another row.

## Column types

Some values are stored as text, so that they stay exact:

| MySQL type | Parquet | JSON lines |
|---|---|---|
| Integers, YEAR | 64-bit integer, unsigned for UNSIGNED columns | number |
| FLOAT, DOUBLE | double | number |
| DECIMAL | text | text |
| DATE, DATETIME, TIME | text | text |
| TIMESTAMP | text, in UTC unless the DSN set another time zone | the same |
| JSON | text | text that holds JSON, so its quotes are escaped |
| BLOB, BINARY, BIT and spatial types | binary | base64 text |
| Other text, ENUM, SET | text | text |

Convert them in the query. Two kinds of values need care:

- MySQL allows dates such as `0000-00-00`, and a TIME up to `838:59:59`. Other tools do not. A
  normal cast then fails. `TRY_CAST` returns NULL instead, which **looks the same as a value
  that was NULL in the database**.
- Read a DECIMAL with the precision and scale of its column. As a floating-point number it is
  no longer exact.

## DuckDB

The examples use a job named `orders`, with the key `id`, in the current folder. For S3, use a
path such as `s3://my-archive/production/orders/*.parquet` and set up
[DuckDB's S3 access](https://duckdb.org/docs/stable/core_extensions/httpfs/s3api).

Compare the number of rows and keys to see if there are duplicates:

```sql
SELECT count(*) AS stored_rows, count(DISTINCT id) AS keys
FROM 'orders/*.parquet';
```

Create a view without duplicates and with proper types:

```sql
CREATE VIEW orders AS
SELECT
  id,
  customer,
  CAST(total AS DECIMAL(12,2)) AS total,
  CAST(placed_on AS DATE) AS placed_on,
  CAST(created_at AS TIMESTAMP) AS created_at,        -- a DATETIME column
  CAST(updated_at || '+00' AS TIMESTAMPTZ) AS updated_at, -- a TIMESTAMP column, in UTC
  details,
  receipt
FROM read_parquet('orders/*.parquet', filename = true)
QUALIFY row_number() OVER (PARTITION BY id ORDER BY filename DESC) = 1;
```

Then query it like any table. `->>` reads a value from a JSON column:

```sql
SELECT id, total, details->>'$.items[0].sku' AS first_sku
FROM orders
WHERE created_at >= '2024-01-01' AND created_at < '2024-02-01'
ORDER BY id;
```

For JSON lines, name the type of every column. DuckDB otherwise guesses them from the first
rows. Declare JSON columns as `VARCHAR`: as `JSON`, every
lookup in them returns NULL.

```sql
CREATE VIEW orders_jsonl AS
SELECT * EXCLUDE (filename) REPLACE (from_base64(receipt) AS receipt)
FROM read_json('orders/*.jsonl.gz',
  format = 'newline_delimited',
  filename = true,
  columns = {
    id: 'UBIGINT', customer: 'VARCHAR', total: 'DECIMAL(12,2)', paid: 'TINYINT',
    placed_on: 'DATE', created_at: 'TIMESTAMP', updated_at: 'VARCHAR',
    details: 'VARCHAR', receipt: 'VARCHAR'
  })
QUALIFY row_number() OVER (PARTITION BY id ORDER BY filename DESC) = 1;
```

A column that is missing from this list is left out without an error.

## Athena

Athena reads
[every file under a table's location](https://docs.aws.amazon.com/athena/latest/ug/tables-location-format.html),
and cannot leave out the `.json` files. So copy the chunk files to a prefix of their own, and
repeat this after each run:

```bash
aws s3 sync s3://my-archive/production/orders/ s3://my-archive/athena/orders/ \
  --exclude "*" --include "*.parquet"
```

```sql
CREATE EXTERNAL TABLE orders_files (
  id bigint,
  customer string,
  total string,
  paid bigint,
  placed_on string,
  created_at string,
  updated_at string,
  details string,
  receipt binary
)
STORED AS PARQUET
LOCATION 's3://my-archive/athena/orders/';
```

`"$path"` is the file that a row came from:

```sql
CREATE VIEW orders AS
SELECT
  id,
  customer,
  CAST(total AS decimal(12,2)) AS total,
  CAST(placed_on AS date) AS placed_on,
  CAST(created_at AS timestamp) AS created_at,
  json_extract_scalar(details, '$.items[0].sku') AS first_sku
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY "$path" DESC) AS version
  FROM orders_files
)
WHERE version = 1;
```

Athena has no unsigned integers. Do not use this table for a BIGINT UNSIGNED column with values
above 9223372036854775807.

## BigQuery

BigQuery reads from Google Cloud Storage. The wildcard leaves out the `.json` files:

```sql
CREATE EXTERNAL TABLE archive.orders_files
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://my-archive/production/orders/*.parquet']
);
```

`_FILE_NAME` is the file that a row came from:

```sql
CREATE VIEW archive.orders AS
SELECT
  id,
  customer,
  CAST(total AS NUMERIC) AS total,
  CAST(placed_on AS DATE) AS placed_on,
  CAST(created_at AS DATETIME) AS created_at,
  JSON_VALUE(details, '$.items[0].sku') AS first_sku
FROM archive.orders_files
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _FILE_NAME DESC) = 1;
```

NUMERIC holds 29 digits before the decimal point and 9 after it. Use BIGNUMERIC for larger
columns.

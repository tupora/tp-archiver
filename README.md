# tp-archiver

tp-archiver moves old rows out of a live database into cheaper storage, in small
verified chunks. It is one static binary that runs once and exits, so any
scheduler can run it: a Kubernetes CronJob, Argo, cron or CI.

**Status: early.** Try it on a copy of your data first.

| | Available | Planned |
|---|---|---|
| Databases | MySQL and compatible servers | PostgreSQL, SQL Server, MongoDB |
| Storage | S3 and S3-compatible stores, local disk or volume | Google Cloud Storage, Azure Blob |
| Formats | Parquet, JSONL, gzipped JSONL | Client-side encryption |

There is no restore command yet. Archives are ordinary Parquet or JSONL files that
other tools can read.

## Quick start

```bash
go install github.com/tupora/tp-archiver/cmd/tp-archiver@latest
```

Copy [examples/config.yaml](examples/config.yaml) to `tp-archiver.yaml`, edit it, then:

```bash
export TP_MYSQL_DSN='user:password@tcp(localhost:3306)/shop'
tp-archiver validate
tp-archiver run -dry-run orders
tp-archiver run orders
tp-archiver tui
```

S3 credentials come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, or from the
workload's IAM role.

## How rows stay safe

Each chunk goes through these steps in order:

1. Write the rows to storage.
2. Read the file back and compare checksums.
3. Write a manifest with the row count and checksum.
4. Save the checkpoint.
5. Delete those rows from the database, by key.

A failure at any step leaves the rows in the database, in the archive, or in both. So
**a crash can archive a chunk twice, but does not lose rows**. Remove duplicates by key
when you read an archive after a failed run.

Deletes repeat the `where` condition, so a row that no longer matches is kept. A row
that is edited between read and delete but still matches is deleted, and the archive
holds the version that was read. Choose a `where` that selects rows nobody edits.

Do not run the same job twice at the same time. The Helm chart prevents this.

## Avoiding slow primary-key scans

Walking a table by its auto-increment key is slow when the filter is on another column:
the database reads long stretches of rows that do not match. These settings
help:

| Setting | What it does | Use it when |
|---|---|---|
| `source.order_by` | Walks an index on the filter column, so only rows in the matching range are read. Rows are still deleted by key. | The filter column is indexed, never NULL, and **grows with the key**, like `created_at` in an append-only table. |
| `source.scan_window` | Limits how many keys one query may scan (default 50000). This is what happens without `order_by`. | The matching rows are spread over the table, or there is no such index. |
| `workers` | Uploads, verifies and deletes several chunks at once. | Storage or deleting is the slow part, and for every purge with `order_by`. It does not speed up reading. |
| `readers` | Reads several parts of the table at once (default 1), with or without `order_by`. | Reading is the slow part and the server has CPU, disk and memory to spare. |

**`order_by` can also make a job much slower.** When the matching rows are spread over the
table, as with `updated_at`, each one costs a separate jump into the table. Finding the
eligible rows in a 5-million-row table larger than MySQL's memory took:

| Matching rows | Default key walk | `order_by` |
|---|---|---|
| Oldest 10%, stored together | 4.1 s | **1.1 s** |
| 0.1%, spread out | 3.8 s | **0.8 s** |
| 1%, spread out | **3.8 s** | 7.3 s |
| 10%, spread out | **3.8 s** | 71.9 s |

So for spread-out rows, use `order_by` only when a very small share matches. At 1% it was
also the faster way once MySQL had 1 GB of memory and the job had four workers.

**Purges with `order_by` need `workers`, not `readers`.** They read only the index, and the
deletes load the rows. Purging that table took:

| Matching rows | MySQL memory | Default key walk, 1 worker | `order_by`, 1 worker | `order_by`, 4 workers |
|---|---|---|---|---|
| Oldest 10% | 1 GB | 13.6 s | 8.8 s | **4.9 s** |
| 1%, spread out | 1 GB | 5.9 s | 8.5 s | **3.1 s** |
| Oldest 10% | 128 MB | 11.1 s | 8.0 s | **7.5 s** |
| 1%, spread out | 128 MB | **8.0 s** | 13.3 s | 13.6 s |

**Archives of spread-out rows with `order_by` need both.** With 4 workers and 1 GB, going
from one reader to four cut an archive of 1% from 7.5 s to 4.7 s. For the oldest 10%, more
readers made no clear difference.

Other conditions in `where` are checked row by row. With `order_by`, old rows that fail
them are read again on every run.

See [docs/benchmarks.md](docs/benchmarks.md) for the method and its limits, and
[docs/pt-archiver-comparison.md](docs/pt-archiver-comparison.md) for the same table
archived with pt-archiver.

Limits that keep these safe:

- `copy` mode allows neither `order_by` nor more than one worker or reader, because it
  resumes from a saved position and could otherwise skip rows.
- With several `readers`, a run ends at the row that was last when it started. Rows added
  after it wait for the next run. `sleep` applies to each reader, so the total load is
  higher with the same setting. The number may change between runs.
- With several `readers`, parts of the table end at key or date positions, so some archive
  files hold fewer rows than `chunk_size`.
- If a row's `order_by` value changes during a run, the row can be archived twice or left
  for the next run, with any number of readers.
- Each worker adds delete load. Set `max_lag` so that the job pauses when a replica
  falls behind.
- MySQL before 8.0 and MariaDB before 10.3 can reuse an auto-increment value after a
  restart if the highest row was deleted. On those servers the highest row is kept.

## Memory use

A job holds at most one chunk for each reader and each worker, plus what it takes to
encode them. A worker lets go of the rows as soon as they are encoded.

- `chunk_size` limits a chunk to a number of rows (default 1000).
- `max_chunk_mb` ends a chunk early when its rows take about that much memory (default
  16). Only tables with wide rows reach it, and their archive files hold fewer rows. A
  single row that is larger is still read whole.

With rows of about 250 bytes, jobs peaked at 30 to 40 MB for purges and JSON lines and at
45 to 70 MB for Parquet, with up to four workers and readers. In a test with chunks that
reach `max_chunk_mb`, Parquet, four workers and a `GOMEMLIMIT` of 460 MB, the peak was about
250 MB. With 32 MB chunks it was about 420 MB.

In a container with a memory limit, the garbage collector works harder when memory use
gets close to 90% of it. Set `GOMEMLIMIT` to choose another value. This is not a
guarantee: a job that needs more than the limit is still killed, and continues safely on
its next run.

## Modes

| Mode | Writes to storage | Deletes from the database |
|---|---|---|
| `archive` | yes | yes |
| `copy` | yes | no |
| `purge` | no | **yes, with no copy kept** |

`copy` only picks up rows with a higher key than the last one it copied. Use a `where`
that leaves out very recent rows, so that transactions still in progress are not skipped.

## Scheduling

- **Kubernetes:** the Helm chart in [charts/tp-archiver](charts/tp-archiver) creates one
  CronJob per schedule. For a single run, use [examples/kubernetes-job.yaml](examples/kubernetes-job.yaml).
- **Argo CD:** [examples/argocd-application.yaml](examples/argocd-application.yaml) deploys
  the chart. Argo CD manages the CronJob, and Kubernetes runs it on schedule.
- **Argo Workflows:** [examples/argo-cronworkflow.yaml](examples/argo-cronworkflow.yaml).
- **cron:** `0 2 * * * tp-archiver run -config /etc/tp-archiver.yaml`

No container image is published yet. Build one with `docker build -t <registry>/tp-archiver .`
and set `image.repository` in the chart.

Logs are JSON on stderr. The exit code is 0 on success, 1 if a job failed, and 2 for a bad
config or bad usage.

## Development

```bash
go test ./...
```

The MySQL integration test runs only when `TP_TEST_MYSQL_DSN` points at a disposable
database. CI always runs it.

New databases implement `Source` and new storage backends implement `Sink`, both in
[internal/core/core.go](internal/core/core.go). See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[FSL-1.1-ALv2](LICENSE.md). You may use, change and redistribute tp-archiver for any
purpose except offering it to others in a competing commercial product or service. Each
version becomes available under Apache 2.0 two years after its release. This is a
source-available license, not an OSI-approved open source license.

tp-archiver is an independent project. It contains no code from Percona Toolkit and is
not affiliated with or endorsed by Percona.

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

`tp-archiver restore` puts archived rows [back into a table](#restoring-rows), and
`tp-archiver verify` [checks an archive](#checking-an-archive). Archives are ordinary Parquet
or JSONL files that other tools can read, too: see
[docs/reading-archives.md](docs/reading-archives.md) for DuckDB, Athena and BigQuery.

## Install

Each [release](https://github.com/tupora/tp-archiver/releases) publishes these, all with the
same version. If that page is still empty, there is no release yet: use Go, or
[build the image yourself](#build-the-image-yourself).

- **Binaries** for Linux and macOS, on amd64 and arm64. `checksums.txt` holds their SHA-256
  checksums:

  ```bash
  sha256sum --check --ignore-missing checksums.txt
  tar -xzf tp-archiver_0.1.0_linux_amd64.tar.gz
  ```

- **Container image**, for amd64 and arm64: `ghcr.io/tupora/tp-archiver:0.1.0`. The tag
  `latest` is the highest released version that is not a pre-release.
- **Helm chart**, which runs the image of the same version:

  ```bash
  helm install tp-archiver oci://ghcr.io/tupora/charts/tp-archiver --version 0.1.0 -f values.yaml
  ```

Image tags and chart versions have no `v`, unlike the Git tag `v0.1.0`. To check that a file
or image was built by this repository's release workflow, run `gh attestation verify` with
`--repo tupora/tp-archiver` and the file or `oci://ghcr.io/tupora/tp-archiver:0.1.0`.

With Go:

```bash
go install github.com/tupora/tp-archiver/cmd/tp-archiver@latest
```

### Build the image yourself

Push the image to a registry that your cluster can pull from. Set its tag in the chart too,
because the chart otherwise asks for the tag of a release:

```bash
docker build -t <registry>/tp-archiver:dev .
docker push <registry>/tp-archiver:dev
helm install tp-archiver charts/tp-archiver -f values.yaml \
  --set image.repository=<registry>/tp-archiver --set image.tag=dev
```

## Quick start

Copy [examples/config.yaml](examples/config.yaml) to `tp-archiver.yaml`, edit it, then:

```bash
export TP_MYSQL_DSN='user:password@tcp(localhost:3306)/shop'
tp-archiver validate
tp-archiver run -dry-run orders
tp-archiver run orders
tp-archiver verify orders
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
**a crash can archive a chunk twice, but does not lose rows**. `restore` handles such
duplicates. If you read an archive in another way after a failed run, first leave out the chunks
that it did not finish. Then remove duplicates by key, and keep the one from the file with the
highest number ([how](docs/reading-archives.md#leave-out-unfinished-chunks)).

Deletes repeat the `where` condition, so a row that no longer matches is kept. A row
that is edited between read and delete but still matches is deleted, and the archive
holds the version that was read. Choose a `where` that selects rows nobody edits.

Invisible columns are archived too, after the visible ones. That includes MySQL's generated
primary key `my_row_id`.

- The job's user needs SELECT on the whole table. MySQL hides columns from users who may
  read only some of them, so `archive` and `copy` jobs stop with an error for such a user.
- MariaDB keeps deleted rows of a system-versioned table in the table's history, with
  their `row_start` and `row_end`. The archive holds those two only if the table declares
  them as columns.
- If `source.table` is a view, only the view's columns are archived, but the delete removes
  the whole row of the table behind it. `archive` and `purge` jobs accept a view only with
  `foreign_keys: ignore`, see [below](#rows-that-other-rows-refer-to).

**A job stops with an error at text that does not convert to Unicode exactly.** The error
names the column, and the chunk with that row is not archived or deleted. This can happen
in every mode, but only with older character sets such as `gbk`, `big5`, `cp932`, `euckr`,
`cp1251` and `ascii`. A purge with `order_by` checks only the `key` and `order_by` columns,
because it reads no others. The check made reading two to four times slower in a small test,
by a few microseconds per row. The UTF-8 and UTF-16 character sets and `latin1` are not
affected and are read without it.

- Some stored codes have no Unicode character, and the server would return `?` or `�` for
  them. Correct those rows, or leave them out with `where`. In the `key` or `order_by`
  column they have to be corrected, because the job also reads positions in the table from
  rows that `where` leaves out.
- Some characters have two codes, for example `≒` in `cp932`. In the `key` or `order_by`
  column only the code that the server converts back to is accepted, because the other one
  could select a different row. In other columns both are archived as the same character,
  and the archive does not show which code was stored.

Do not change the table's columns while a job runs, and do not add foreign keys that refer
to it.

**Use a new job name for another table or database.** Otherwise one archive holds rows of both.

Do not run the same job twice at the same time. The Helm chart prevents this.

### Rows that other rows refer to

**A row stays, and is not archived, while another row refers to it through a foreign key.**
Without this, the server would delete the other row too (`ON DELETE CASCADE`), empty its
reference (`SET NULL`), or refuse the delete and stop the job (`RESTRICT` and `NO ACTION`).
A later run takes the row once nothing refers to it.

- This applies to `archive` and `purge` jobs, and to foreign keys from any database on the
  server. The job logs those that it found when it starts.
- To archive a parent and its children, use one job for each table, and run the job for the
  child table first.
- In a table that refers to itself, a parent stays until its children are gone, so a tree can
  take several runs. Rows that refer to each other in a circle stay. A row that refers to
  itself is taken only with `CASCADE` or `SET NULL`, because the server refuses the others.
- The delete checks again, with the rows locked. A new child row either keeps its parent or
  waits for the delete and is then refused. If it keeps a parent that is already archived, a
  later run archives that row a second time. This transaction is always `REPEATABLE READ`,
  whatever the DSN sets, because `READ COMMITTED` does not lock enough. Inserts into both
  tables can wait for it.
- **References without a declared foreign key cannot be seen.** Leave such rows out with
  `where`.
- A foreign key that is added while a job runs is only seen by the next run. A child row
  that is added during the delete with `foreign_key_checks` turned off can be missed too,
  because it does not lock its parent.

The user needs these rights, or the job stops before it reads any rows:

| Right | Why |
|---|---|
| `SELECT` and `DELETE` on the table | To read the rows and to delete them. |
| `PROCESS` on `*.*` | To see all foreign keys. MySQL hides those of tables that the user has no rights to, but a delete still acts on them. Needed even if there are none. |
| `SELECT` on every table with a foreign key to this one | To find the rows that refer to it. |

```sql
GRANT PROCESS ON *.* TO 'archiver';
GRANT SELECT ON shop.order_items TO 'archiver';
```

The job also stops with an error if:

- `source.table` is a view. The job cannot tell for certain which table is behind it.
- The index that a foreign key uses in the table is invisible or ignored.
- The foreign key refers to columns that are not unique, and MySQL 5.7 runs with
  `innodb_locks_unsafe_for_binlog`, which turns off the locks that the delete needs.
- The two columns of a foreign key differ in type, character set or collation, in the members
  of an ENUM, or in the digits of a DECIMAL or a time. The server allows this in some cases,
  but compares such values differently than a query does. This also applies to a CHAR and a
  VARCHAR with a collation that does not ignore spaces at the end (`utf8mb4_0900_*` and
  `*_nopad_*`).
- MySQL 5.7 or MariaDB cannot list the foreign key exactly. This can happen when the names of
  two tables differ only in letters outside A to Z, or when a name has many of them.

**`foreign_keys: ignore` in the `source` block turns all of this off.** The job then deletes
rows whatever refers to them, so rows of other tables can be deleted or changed **without
being archived**. It does not need `PROCESS`. Use it if you are sure that nothing refers to
the table, or if you want the server to do this.

If foreign keys refer to the table, each row that is read costs a look into an index of each
child table, and each chunk needs a few more statements to delete. Rows that are kept are
read again on every run. Other tables are read and deleted as if the setting were `ignore`.

### Options in the MySQL DSN

The DSN needs no options. Some would change values as they are read, so that the archive
differs from the deleted row. This applies to the replica's DSN too:

| Option | What happens |
|---|---|
| `parseTime`, `interpolateParams`, `tinyInt1IsBool`, `columnsWithAlias` | Overridden: always off. `loc` and `timeTruncate` then have no effect. |
| `charset`, `collation`, `character_set_client`, `character_set_connection`, `character_set_results` | The job stops with an error unless the connection uses `utf8mb4`. |
| `sql_mode` with `PAD_CHAR_TO_FULL_LENGTH` | The job stops with an error. |
| `transaction_isolation` (or `tx_isolation`) set to `READ-UNCOMMITTED`, or written with `@@` and no scope | The job stops with an error. |
| `autocommit=0` | The job stops with an error. |
| `system_versioning_asof` (MariaDB) | The job stops with an error unless it is `DEFAULT`. |
| `foreign_key_checks=0`, `completion_type`, `sql_select_limit` | `archive` and `purge` jobs stop with an error, unless `foreign_keys` is `ignore`. |

The refused settings are checked on the server for every connection, so its own
configuration can cause these errors as well.

Other options are passed on.

### Time zones

Jobs run in UTC, whatever the server's time zone is:

- TIMESTAMP values are archived in UTC. DATETIME values are archived as they are stored.
- **`NOW()` and `CURDATE()` in `where` are in UTC too.** If a DATETIME column holds local
  time, comparing it with them is off by the difference. In zones behind UTC, such as those
  in the Americas, **the job then takes rows that are hours too new**.
- **Dates written in `where` are compared with TIMESTAMP columns as UTC.** In zones ahead of
  UTC, such as those in Asia, `ts < '2024-01-01'` also takes rows from the first hours after
  midnight local time.
- **`CURDATE()` compared with a TIMESTAMP column means midnight UTC**, on both sides of UTC.
  At 21:00 in a zone at -05:00, `ts < CURDATE()` takes rows up to 19 hours newer than local
  midnight would. Comparing a TIMESTAMP column with `NOW()` is not affected.

If your `where` conditions mean local time, set that time zone in the DSN, for example
`time_zone=%27-05:00%27`. TIMESTAMP values are then archived in that zone, and the archive
does not record which one it was.

Prefer an offset like that to a zone that sets its clocks back, such as `America/New_York`.
There, one hour a year is ambiguous: two different times are archived as the same value. Do
not use a TIMESTAMP column as `key` or `order_by` with such a zone, because rows can be
skipped, and rows that were not archived can be deleted.

**Changing the time zone of a `copy` job whose `key` is a TIMESTAMP column** needs care. This
includes upgrading from a version that used the server's time zone. The job resumes from a
position saved in the old zone, so it can skip rows: 7 hours of them when going from +07:00
to UTC. Before the next run, do one of these:

- Give the job a new name.
- While the job is not running, run `tp-archiver reset <job>`. It clears `cursor` and keeps
  `next_seq` as it is; add `-yes` to skip the question.

Either way the job copies the table again from the start, so rows it had already copied are
archived a second time. **Never delete `state.json`**: it says
which chunks count, and the job does not run without it while it finds older chunks. An older
copy of the file from a backup does the same harm. `verify` and `restore` need the file, too.

## Checking an archive

```bash
tp-archiver verify            # every job in the config
tp-archiver verify orders
tp-archiver verify -from 120 -to 180 orders
```

This reads every file of the archive again and compares its size and SHA-256 with the
manifest next to it. It needs no database. `-from` and `-to` are chunk numbers, as in the file
names, and both ends are included.

**The exit code is 1 if anything is missing or changed.** Each problem is one line in the log,
and the last line for each job has the totals. If storage cannot be read, for example because
access is denied, the log says so and does not call the file missing. After three such errors
in a row, the check of that job stops.

- S3 only says that a file is missing if the user has `s3:ListBucket`. Without it, a missing
  file looks like denied access, and `verify` and `restore` fail. `s3:GetObject` is needed as well.
- **A gap in the numbers is not always a loss.** A failed run uses up numbers without
  finishing their chunks. Those rows were not deleted. `state.json` lists these numbers, and
  they are not problems.
- Versions before the `verify` command did not record them. A missing manifest from that time
  is reported as a problem that may be harmless, and the log compares the number of rows in
  the manifests with the number that the job counted. This is a hint and no proof.
- `verify` also looks for chunks after the last number in `state.json`, unless you use `-to`.
  See the next section.
- A `purge` job keeps no copy, so there is nothing to check.

### If `state.json` does not know of some chunks

There are two causes, and the commands use the times in the files to tell them apart:

- **`state.json` was deleted, or replaced by an older copy.** The chunks that it does not know of
  can hold the only copy of their rows. `verify` reports a problem. `restore` stops, and so does
  `run`, before it writes or deletes anything.
- **A run died while it wrote them.** Their rows were not deleted. `verify` and `restore` leave these
  files out, with their number in a warning. The next run keeps the complete ones, continues after
  them, and archives their rows again if they still match.

The times cannot always show the first cause: not if the copy was made during a run, nor if an
older version created `state.json`. Then you see the warning, too, and the next run keeps
the chunks in the same way, so nothing is overwritten. Before that run, `restore` leaves them out. A
run that died leaves at most as many chunks as the job has `workers`. **If there are more, treat it as
the first cause.**

To repair it, suspend the job first. Put the newest `state.json` back. If no copy knows of all chunks,
edit the file. If there is no file, create one with `{"job": "orders", "next_seq": 0}` and the name of
your job; the totals then start at 0, and a `copy` job copies the table again.

1. Set `next_seq` to one more than the highest number in the names of the job's files.
2. Remove `unfinished_from`.
3. Remove `unfinished`. **If you leave it in, `restore` can skip rows without an error**: a copy made
   during a run lists chunks there that were finished later.

Then run `verify`. It reports numbers without a manifest as problems that may be harmless, and
`restore` needs `-skip-missing` to go past them. Chunks that a version without this check already
overwrote are lost.

After this repair, files that a failed run left behind count as well. If a row was edited after
such a run, `restore` can bring back the older version of it.

The check needs about 100 small reads from storage at the start of each `archive` and `copy` run.

## Restoring rows

```bash
tp-archiver restore -dry-run orders
tp-archiver restore orders
tp-archiver restore -table orders_old orders
```

This inserts the rows of an archive into the table they came from, or into the one that
`-table` names. It connects with the job's `source.dsn_env`. To restore into another
database, set that variable to another DSN.

**If the job still runs on a schedule, suspend it first.** Otherwise its next run archives and
deletes the restored rows again when they match `where`. To keep them out of its reach, restore
into another table: `CREATE TABLE orders_old LIKE orders`.

| Option | What it does |
|---|---|
| `-dry-run` | Reads and checks the files, and counts the rows that are not in the table yet. Changes nothing. A row that was archived twice counts twice. |
| `-table NAME` | Restores into this table, in the same database. |
| `-from N`, `-to N` | Restores only the chunks with these numbers. |
| `-skip-missing` | Goes on when a chunk has no manifest. If that chunk held the newest version of a row, an older one can come back. |

What you can rely on:

- **Rows that are in the table already are left as they are**, whatever the archive has. Rows are
  recognised by the job's `key`, which must identify a row, as for archiving.
- **The newest version of a row wins** if it was archived more than once. Chunks are restored
  from the highest number to the lowest. If you restore ranges one by one, start with the
  highest. There is one exception: if a row changed its `order_by` value during a run with
  several `readers`, either version can be restored.
- **Rows of different tables are not mixed.** Without `-table`, the rows must be from the table in
  the config. If the archive has rows of several tables, the restore stops before it inserts any,
  and says which chunks to restore separately. Archives of versions before the `restore` command
  do not say which table their rows are from, and no archive says which database.
- **An interrupted restore can be run again.** It goes on where it stopped.
- Each file is compared with its manifest before any of its rows are inserted. The restore stops
  at the first file that is missing or damaged. You can restore the chunks before and after it
  with `-from` and `-to`. If it held the newest version of a row, an older one may then come back.
- **Rows come back exactly as they were archived, or not at all.** Each chunk is one transaction.
  Before it is committed, its rows are read again and compared with the archive. If the table or a
  trigger would change a value, the restore stops with an error and undoes the chunk. What the
  archive does not hold cannot be compared, see [JSON](#json-columns).

The table must exist, use InnoDB or another engine with transactions, and have the same columns
and types as when the rows were archived. If columns were added or removed since then, the restore
stops with an error. Create a table with the old columns, and copy the rows from there with your
own `INSERT ... SELECT`. Do not change the table while a restore runs.

The restore also stops if a type was changed so that values would read the same but mean something
else, such as from DOUBLE to FLOAT or from TIMESTAMP to DATETIME. Archives of versions before the
`restore` command do not record the types, so there this is not noticed.

- The user needs SELECT and INSERT on the whole table. A dry run needs only SELECT.
- **Foreign keys are checked.** If a parent row is missing, the restore stops and says so, so
  restore parent tables first. If rows refer to older rows of the same table, the order of the
  chunks gets in the way. Then add `foreign_key_checks=0` to the DSN for this restore. The server
  does not check the restored rows later, so look for missing parents yourself.
- If another row has the same value in a unique index, the restore stops. It never replaces or
  skips such a row.
- If a text `key` was archived in two spellings that the table takes for the same, such as `abc` and
  `ABC`, the table cannot hold both, and the restore stops. Restore into another table where the key
  has a collation that tells them apart, such as `utf8mb4_bin`, and copy the rows that you want.
- `INSERT` triggers run for restored rows.
- Generated columns are computed again, and must give the archived value. MariaDB sets new
  `row_start` and `row_end` times.
- Use the same `time_zone` in the DSN as the archive job, or none if that had none. Otherwise
  TIMESTAMP values are off by the difference. The archive does not record the zone, so this
  cannot be checked. Versions that did not use UTC used the server's time zone.
- JSONL files do not show which texts are encoded binary values. The manifests of older versions
  do not say it either, so the types of the table's columns decide. For such an archive, make
  sure that no column has changed between text and binary.
- The names in `source.table` and `-table` must be tables. Views are refused.

### JSON columns

MySQL can keep values inside JSON that are not JSON types, for example from
`JSON_OBJECT('at', NOW())`. The archive has only the text of the document. So after a restore:

- **Dates, times and binary values inside JSON are strings** with the same text. `JSON_TYPE` then
  says `STRING`, and comparing them with a DATETIME, for example, can give another result.
- Numbers that were stored as DECIMAL are DOUBLE or INTEGER, such as `1.1` for `1.10`. If digits
  would be lost, the restore stops.

Documents that were stored as JSON text do not have such values. MariaDB stores JSON as text and is
not affected.

### Speed and memory

The restore holds one chunk in memory. 300,000 small rows took 12 s in a small test, with a
peak of 38 MB.

## Avoiding slow primary-key scans

Walking a table by its auto-increment key is slow when the filter is on another column:
the database reads long stretches of rows that do not match. These settings
help:

| Setting | What it does | Use it when |
|---|---|---|
| `source.order_by` | Walks an index on the filter column, so only rows in the matching range are read. Rows are still deleted by key. | The filter column is indexed, never NULL, and **grows with the key**, like `created_at` in an append-only table. |
| `source.scan_window` | Limits how many keys one query may scan (default 50000). This is what happens without `order_by`. | The matching rows are spread over the table, or there is no such index. |
| `workers` | Uploads, verifies and deletes several chunks at once. | Storage or deleting is the slow part, as in most purges with `order_by`. It does not speed up reading. |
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
also the faster way to purge once MySQL had 1 GB of memory, most of all with four workers.

**Purges with `order_by` gain more from `workers` than from `readers`,** if MySQL has enough
memory for the pages that the job touches. They read only the key and `order_by` columns, and
the deletes load the rows. If `where` also uses a column outside that index, reading has to
load rows too, and `readers` may help; this was not measured.

With one worker, an extra connection helps to load rows that are spread out, if the key is an
integer primary key and MySQL's buffer pool has at least 256 MB. It only reads, but it does add
some load during the deletes. If MySQL limits how many connections the user may have, allow three
for such a job: one reads, one deletes and one loads rows. Each further reader needs one more.
With too few, the job can fail, but it never deletes wrong rows. Purging that table took:

| Matching rows | MySQL memory | Default key walk, 1 worker | `order_by`, 1 worker | `order_by`, 4 workers |
|---|---|---|---|---|
| Oldest 10% | 1 GB | 11.2 s | 6.2 s | **3.3 s** |
| 1%, spread out | 1 GB | 6.2 s | 5.2 s | **3.0 s** |
| Oldest 10% | 128 MB | 11.1 s | 8.0 s | **7.5 s** |
| 1%, spread out | 128 MB | **8.0 s** | 13.3 s | 13.6 s |

The two memory sizes were measured on different machines, so compare only within a row. With
128 MB, more workers did not help with spread-out rows. They only add load there.

**Archives of spread-out rows with `order_by` need both.** With 4 workers and 1 GB, going
from one reader to four cut an archive of 1% from 7.5 s to 4.7 s
([results](docs/pt-archiver-comparison.md#several-readers)). For the oldest 10%, more
readers made no clear difference.

Other conditions in `where` are checked row by row. With `order_by`, old rows that fail
them are read again on every run.

See [docs/benchmarks.md](docs/benchmarks.md) for the method and its limits, and
[docs/pt-archiver-comparison.md](docs/pt-archiver-comparison.md) for the same table
archived with pt-archiver.

Limits that keep these safe:

- `copy` mode allows neither `order_by` nor more than one worker or reader, because it
  resumes from a saved position and could otherwise skip rows.
- An ENUM or SET column cannot be `key` or `order_by`: the job stops with an error before
  it reads any rows. MySQL sorts these columns by member number but compares them with text
  by alphabet, so rows would be left out. They can be used in `where`.
- With several `readers`, a run ends at the row that was last when it started. Rows added
  after it wait for the next run. `sleep` applies to each reader, so the total load is
  higher with the same setting. The number may change between runs.
- With several `readers`, parts of the table end at key or date positions, so some archive
  files hold fewer rows than `chunk_size`.
- If a row's `order_by` value changes during a run, the row can be archived twice or left
  for the next run, with any number of readers.
- With `order_by`, rows that are kept because others refer to them are read again on every run,
  like those that fail other conditions.
- Each worker adds delete load. Set `max_lag` so that the job pauses when a replica
  falls behind.
- MySQL before 8.0 and MariaDB before 10.3 can reuse an auto-increment value after a
  restart if the highest row was deleted. On those servers the highest row is kept.

## Memory use

A job holds at most one chunk for each reader and each worker, plus what it takes to
encode them. A worker lets go of the rows as soon as they are encoded.

- `chunk_size` limits a chunk to a number of rows (default 1000).
- `max_chunk_mb` ends a chunk early when its rows take about that much memory (default
  16). With the default `chunk_size`, only rows of about 16 kB or more reach it. With a
  `chunk_size` of 50000, about 335 bytes are enough, counting 32 bytes for every column on
  top of its text. A single row that is larger than the limit is still read whole.

**Chunks that end early are smaller, so there are more of them.** The archive gets more files,
storage more requests, and `sleep` applies after each one. A job with wide rows or a large
`chunk_size` can therefore take much longer than in versions without this limit. To get the
old pace back, raise `max_chunk_mb` (up to 1024) if there is memory for it, or lower `sleep`.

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

- **Kubernetes:** the Helm chart creates one CronJob per schedule. Its settings are in
  [values.yaml](charts/tp-archiver/values.yaml). For a single run, use [examples/kubernetes-job.yaml](examples/kubernetes-job.yaml).
- **Argo CD:** [examples/argocd-application.yaml](examples/argocd-application.yaml) deploys
  the published chart. Argo CD manages the CronJob, and Kubernetes runs it on schedule.
- **Argo Workflows:** [examples/argo-cronworkflow.yaml](examples/argo-cronworkflow.yaml).
- **cron:** `0 2 * * * tp-archiver run -config /etc/tp-archiver.yaml`

The chart and the examples use the published image. See [Install](#install).

Logs are JSON on stderr. The exit code is 0 on success, 1 if a job failed or `verify` found a
problem, and 2 for a bad config or bad usage.

## Development

```bash
go test ./...
```

The MySQL integration test runs only when `TP_TEST_MYSQL_DSN` points at a disposable
database. CI always runs it.

New databases implement `Source` and `Target`, and new storage backends implement `Sink`, all in
[internal/core/core.go](internal/core/core.go). See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[FSL-1.1-ALv2](LICENSE.md). You may use, change and redistribute tp-archiver for any
purpose except offering it to others in a competing commercial product or service. Each
version becomes available under Apache 2.0 two years after its release. This is a
source-available license, not an OSI-approved open source license.

tp-archiver is an independent project. It contains no code from Percona Toolkit and is
not affiliated with or endorsed by Percona.

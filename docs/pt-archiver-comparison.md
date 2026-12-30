# Comparison with pt-archiver

How fast is tp-archiver next to pt-archiver 3.7.2, the archiving tool in Percona Toolkit,
on the same MySQL table?

## Conclusions

**tp-archiver has changed since most of these runs.** It can now use several `readers`, its
purges with `order_by` read only the key and `order_by` columns, and Parquet takes less
memory. With 1 GB of memory for MySQL and four at once
([results](#reading-less-and-using-less-memory), percentages from unrounded medians):

- **Purges were faster than four pt-archiver processes** in all three benchmarks that compared
  them, by 7 to 34% comparing the medians of the fastest setup. For the spread-out rows, that is
  where tp-archiver was half as fast before. In the most reliable benchmark, the third, the lead
  was 30% for old rows and 7% for spread-out rows, where the ranges of the runs overlap.
- **Archives of old rows were faster too,** by 16 to 23%. Archives of spread-out rows were 20 to
  22% slower in two of the benchmarks and 6% faster in the other.
- **tp-archiver used 30 to 70 MB,** and the four pt-archiver processes 131 MB together.

The rest of this section is about the earlier version.

The first comparison gave MySQL 128 MB of memory for a 1.4 GB table. It was then repeated
with 1 and 2 GB, on other CI machines, and some of the answers differ.

**With 1 or 2 GB of memory** ([results](#with-more-memory)):

- **One against one, tp-archiver was faster in all four jobs.** Comparing the medians of
  the fastest setup of each, it took 22 to 45% less time. Its slowest run beat
  pt-archiver's fastest every time.
- **Four at once on spread-out rows, pt-archiver was about twice as fast** as tp-archiver
  with four `workers`: 2.6 to 3.0 s against 4.7 to 6.2 s. Adding workers hardly helped there.
- **Four tp-archiver jobs, each with its own date range and `order_by`, close that gap.** In
  a [separate test](#splitting-tp-archiver-by-date-range) with 1 GB they purged the spread-out
  rows in 3.1 s, against 3.5 s for four pt-archiver processes and 7.3 s for one job with
  four workers. With 2 GB they were at least level with pt-archiver. Without `order_by`,
  splitting by date did not help.
- **Four at once on old rows stored together, tp-archiver was slightly faster,** by 8 to
  15% comparing medians. In one of the four comparisons the ranges of the runs overlap.
- **On the date index with spread-out rows, it depends on how many run at once.** One
  against one, tp-archiver took 12 to 23% less time than pt-archiver. With four at once it
  took about three times as long, unless it was split into four jobs. For a single job,
  leaving `order_by` out was the fastest way to run tp-archiver there.

**With 128 MB of memory:**

- **When pt-archiver is tuned, the two are close.** Comparing the fastest setup of each,
  one tp-archiver worker took 15 to 29% less time than one pt-archiver process. Part of
  that is concurrency: one worker reads ahead on a second connection, while one process
  does one thing at a time.
- **With four at once on old rows stored together, there is no clear winner.** The ranges
  of the runs overlap. pt-archiver has no option for this: it was started four times, each
  with its own date range.
- **pt-archiver was faster at walking the date index for spread-out rows,** in all four
  comparisons: 20.7 s against 25.4 s for a purge and 21.5 s against 24.9 s for an archive,
  and with four at once 16.6 s against 21.4 s and 16.5 s against 21.5 s. With one worker,
  tp-archiver read about twice as much from disk, because it
  [reads while it deletes](#why-the-date-index-was-slower-for-spread-out-rows). Both tools
  have a faster setup for this job.
- **With default options the gap is large:** 20.2 s against 273.7 s for the oldest 10%.
  pt-archiver deletes and commits one row at a time unless told otherwise.
- **Both were correct.** In all 118 runs, no row was lost, archived twice, or deleted
  without matching.

| Job | Fastest pt-archiver, 1 process | Fastest tp-archiver, 1 worker |
|---|---|---|
| Purge the oldest 10% | 15.1 s (14.7 to 16.4) | 12.4 s (12.1 to 13.1) |
| Archive the oldest 10% | 17.1 s (16.7 to 17.2) | 14.6 s (14.4 to 15.3) |
| Purge 1%, spread out | 13.2 s (12.9 to 16.1) | 9.6 s (9.4 to 10.2) |
| Archive 1%, spread out | 14.2 s (13.5 to 15.3) | 10.0 s (9.5 to 10.6) |

## Differences that affect the numbers

- When archiving, tp-archiver syncs each chunk to disk, reads it back to compare
  checksums, and saves its progress before it deletes. pt-archiver documents that it
  flushes its file. The archive times do not buy the same guarantees.
- Every pt-archiver archive run except the default one used `--buffer`, which flushes the
  file once per commit instead of after every row. Its manual says that this is faster but
  can lose data in a crash.
- pt-archiver wrote tab-separated text. tp-archiver wrote JSON lines, or Parquet by default.

## Tuning pt-archiver

The times here are from the runs with 128 MB.

- Set `--limit` and `--commit-each`. The defaults are one row per query and per commit.
- For old rows stored together, add `--bulk-delete`, and `i=` with the date index. These
  cut the purge from 70.3 s to 21.0 s and then to 15.1 s.
- For spread-out rows, `--bulk-delete` did not help (16.0 s against 13.2 s), because each
  bulk delete scans the chunk's whole key range again. With 1 or 2 GB, `--bulk-delete` with
  `i=` was as fast as deleting row by row, and splitting it over four processes by date
  range was more than three times as fast.
- Give `--commit-each` together with `--bulk-delete`. The manual says that the second
  implies the first, but without it 3.7.2 sent an extra statement for every row. In a trial
  on 200,000 rows, adding it cut a purge from 3.7 s to 0.7 s. This is a
  [known report](https://bugs.launchpad.net/bugs/1610259).
- `--primary-key-only` made no measurable difference to these purges.

## Method

- MySQL 8.4.13 on a GitHub Actions runner with 4 CPUs, 28 December 2026.
- The table, the cold start before every run and the server settings are those of the
  [scan benchmarks](benchmarks.md): 5,000,000 rows, 1,223 MB, a 128 MB buffer pool unless
  stated otherwise, and no binary log. Connections are not encrypted.
- pt-archiver is the unmodified program from the `percona/percona-toolkit:3.7.2` image.
  Both tools run in that container and are started in the same way.
- Every pt-archiver run, including "default options", also has `--no-version-check`,
  `--no-check-charset`, `--charset utf8mb4` and `--no-safe-auto-increment`. The last one
  turns off a protection that MySQL 8 does not need, and that tp-archiver skips there too.
- Both use chunks of 1,000 rows, except pt-archiver with default options.
- "Statements" includes preparing and closing prepared statements, so most tp-archiver
  queries count three times and pt-archiver's count once.
- Archives go to a local disk.
- Times are for the whole command. They are medians of three runs unless stated
  otherwise, with the fastest and slowest in brackets. A run is stopped after 300 s.
- After every run, the rows missing from the table are compared with the rows that should
  have been deleted, and with the rows in the archive, including the payload.

"Date index" means `i=` in pt-archiver's DSN and `order_by` in tp-archiver.

## Results

### Purge, oldest 10% (499,999 rows)

| Setup | Total | Statements | Read from disk |
|---|---|---|---|
| pt-archiver, default options | 273.7 s (267.2 to 274.9) | 1500027 | 1622 MB |
| pt-archiver, 1000 rows per commit | 70.3 s (69.4 to 71.4) | 506024 | 2549 MB |
| pt-archiver, bulk delete | 21.0 s (20.8 to 22.4) | 6525 | 2591 MB |
| pt-archiver, bulk delete, keys only | 20.8 s (19.7 to 21.1) | 6525 | 2601 MB |
| pt-archiver, bulk delete, date index | 15.1 s (14.7 to 16.4) | 6525 | 333 MB |
| pt-archiver, bulk delete, date index, 4 processes | 11.4 s (9.7 to 12.5) | 6598 | 645 MB |
| tp-archiver, default options | 20.2 s (20.1 to 20.6) | 3612 | 1816 MB |
| tp-archiver, 4 workers | 17.6 s (17.3 to 18.7) | 3685 | 2132 MB |
| tp-archiver, date index | 12.4 s (12.1 to 13.1) | 3012 | 417 MB |
| tp-archiver, date index, 4 workers | 10.3 s (10.0 to 11.0) | 3069 | 653 MB |

### Purge, 1% spread out (50,125 rows)

| Setup | Total | Statements | Read from disk |
|---|---|---|---|
| pt-archiver, default options | 30.5 s (29.9 to 31.0) | 150405 | 1359 MB |
| pt-archiver, 1000 rows per commit | 13.2 s (12.9 to 16.1) | 50758 | 1471 MB |
| pt-archiver, bulk delete | 16.0 s (15.6 to 17.1) | 684 | 1800 MB |
| pt-archiver, bulk delete, keys only | 16.0 s (15.1 to 18.1) | 684 | 1805 MB |
| pt-archiver, bulk delete, date index | 20.7 s (20.4 to 21.0) | 684 | 1210 MB |
| pt-archiver, bulk delete, date index, 4 processes | 16.6 s (16.5 to 17.0) | 762 | 2043 MB |
| tp-archiver, default options | 9.6 s (9.4 to 10.2) | 915 | 1528 MB |
| tp-archiver, 4 workers | 9.0 s (8.9 to 10.2) | 939 | 1475 MB |
| tp-archiver, date index | 25.4 s (24.8 to 25.6) | 318 | 2392 MB |
| tp-archiver, date index, 4 workers | 21.4 s (21.4 to 21.5) | 330 | 2144 MB |

### Archive, oldest 10% (499,999 rows)

| Setup | Total | Statements | Read from disk | Archive size |
|---|---|---|---|---|
| pt-archiver, default options | over 300 s (one run) | 1500025 | 1308 MB | 116 MB |
| pt-archiver, 1000 rows per commit | 72.8 s (72.8 to 77.9) | 506024 | 2547 MB | 116 MB |
| pt-archiver, bulk delete | 22.5 s (21.9 to 23.9) | 6525 | 2572 MB | 116 MB |
| pt-archiver, bulk delete, date index | 17.1 s (16.7 to 17.2) | 6525 | 398 MB | 116 MB |
| pt-archiver, bulk delete, date index, 4 processes | 10.9 s (10.7 to 11.7) | 6598 | 593 MB | 116 MB |
| tp-archiver, default options (Parquet) | 22.1 s (21.5 to 22.3) | 3612 | 1730 MB | 18 MB |
| tp-archiver, JSON lines | 21.1 s (20.9 to 22.1) | 3612 | 1715 MB | 145 MB |
| tp-archiver, JSON lines, 4 workers | 18.6 s (18.6 to 18.8) | 3727 | 2116 MB | 145 MB |
| tp-archiver, JSON lines, date index | 14.6 s (14.4 to 15.3) | 3012 | 396 MB | 145 MB |
| tp-archiver, JSON lines, date index, 4 workers | 11.6 s (11.3 to 12.2) | 3121 | 633 MB | 145 MB |

The default pt-archiver run had deleted every row when it was stopped, but had not exited.

### Archive, 1% spread out (50,125 rows)

| Setup | Total | Statements | Read from disk | Archive size |
|---|---|---|---|---|
| pt-archiver, default options | 31.9 s (29.9 to 32.9) | 150405 | 1357 MB | 12 MB |
| pt-archiver, 1000 rows per commit | 14.2 s (13.5 to 15.3) | 50758 | 1432 MB | 12 MB |
| pt-archiver, bulk delete | 16.3 s (15.5 to 17.9) | 684 | 1840 MB | 12 MB |
| pt-archiver, bulk delete, date index | 21.5 s (20.9 to 21.5) | 684 | 1272 MB | 12 MB |
| pt-archiver, bulk delete, date index, 4 processes | 16.5 s (16.4 to 16.7) | 762 | 2016 MB | 12 MB |
| tp-archiver, default options (Parquet) | 10.6 s (9.7 to 10.6) | 915 | 1542 MB | 2 MB |
| tp-archiver, JSON lines | 10.0 s (9.5 to 10.6) | 915 | 1482 MB | 15 MB |
| tp-archiver, JSON lines, 4 workers | 10.0 s (9.0 to 10.0) | 930 | 1480 MB | 15 MB |
| tp-archiver, JSON lines, date index | 24.9 s (24.7 to 26.8) | 318 | 2347 MB | 15 MB |
| tp-archiver, JSON lines, date index, 4 workers | 21.5 s (21.4 to 21.7) | 326 | 2176 MB | 15 MB |

The payload in the test table compresses well, so the Parquet sizes are not typical.

### With more memory

The same comparison with a buffer pool of 1 GB and of 2 GB. 1 GB holds what the date index
setups read (240 to 750 MB), but not the whole table, which the other setups walk. 2 GB
holds the table and its indexes. Each size ran on its own machine, so compare the tools
within a column. pt-archiver's default options were left out.
All 216 runs finished, and none lost, duplicated or wrongly deleted a row.

| Job and setup | 1 GB | 2 GB |
|---|---|---|
| **Purge, oldest 10%** | | |
| pt-archiver, 1000 rows per commit | 56.8 s (56.7 to 58.5) | 50.8 s (50.2 to 51.0) |
| pt-archiver, bulk delete | 16.9 s (16.6 to 16.9) | 11.8 s (11.7 to 12.0) |
| pt-archiver, bulk delete, keys only | 16.5 s (16.1 to 17.2) | 11.5 s (11.4 to 11.6) |
| pt-archiver, bulk delete, date index | 9.3 s (8.8 to 10.0) | 9.0 s (8.1 to 9.1) |
| pt-archiver, bulk delete, date index, 4 processes | 4.3 s (4.0 to 5.1) | 4.0 s (3.8 to 4.1) |
| tp-archiver, default options | 11.3 s (11.1 to 11.3) | 10.4 s (10.1 to 10.5) |
| tp-archiver, 4 workers | 9.5 s (8.9 to 9.5) | 8.6 s (8.6 to 8.6) |
| tp-archiver, date index | 6.4 s (6.4 to 6.9) | 6.6 s (5.8 to 6.8) |
| tp-archiver, date index, 4 workers | 3.7 s (3.4 to 3.7) | 3.7 s (3.4 to 3.7) |
| **Purge, 1% spread out** | | |
| pt-archiver, 1000 rows per commit | 10.6 s (10.0 to 10.8) | 8.8 s (8.4 to 9.0) |
| pt-archiver, bulk delete | 13.0 s (11.5 to 14.6) | 10.1 s (9.8 to 10.3) |
| pt-archiver, bulk delete, keys only | 12.1 s (11.4 to 12.2) | 9.8 s (9.1 to 10.2) |
| pt-archiver, bulk delete, date index | 10.2 s (10.0 to 10.5) | 8.5 s (8.4 to 8.8) |
| pt-archiver, bulk delete, date index, 4 processes | 2.7 s (2.6 to 2.9) | 2.6 s (2.6 to 2.8) |
| tp-archiver, default options | 6.1 s (6.0 to 6.7) | 4.8 s (4.6 to 5.1) |
| tp-archiver, 4 workers | 6.1 s (6.1 to 6.5) | 4.7 s (4.7 to 4.9) |
| tp-archiver, date index | 9.0 s (8.7 to 9.3) | 6.9 s (6.9 to 7.1) |
| tp-archiver, date index, 4 workers | 8.4 s (8.2 to 10.7) | 7.0 s (6.9 to 7.0) |
| **Archive, oldest 10%** | | |
| pt-archiver, 1000 rows per commit | 61.4 s (60.9 to 61.5) | 54.6 s (53.8 to 54.7) |
| pt-archiver, bulk delete | 18.8 s (18.5 to 18.9) | 13.5 s (13.5 to 13.6) |
| pt-archiver, bulk delete, date index | 10.8 s (10.5 to 11.1) | 10.7 s (10.4 to 10.9) |
| pt-archiver, bulk delete, date index, 4 processes | 5.3 s (5.0 to 5.7) | 4.9 s (4.9 to 5.0) |
| tp-archiver, default options (Parquet) | 12.8 s (12.7 to 14.6) | 12.6 s (12.2 to 13.3) |
| tp-archiver, JSON lines | 13.8 s (12.7 to 15.6) | 12.5 s (12.2 to 13.0) |
| tp-archiver, JSON lines, 4 workers | 10.0 s (9.3 to 10.5) | 9.2 s (8.3 to 9.6) |
| tp-archiver, JSON lines, date index | 8.1 s (8.0 to 8.2) | 8.4 s (8.0 to 8.6) |
| tp-archiver, JSON lines, date index, 4 workers | 4.6 s (4.3 to 5.0) | 4.5 s (4.4 to 4.8) |
| **Archive, 1% spread out** | | |
| pt-archiver, 1000 rows per commit | 11.1 s (11.0 to 11.2) | 9.3 s (9.3 to 9.4) |
| pt-archiver, bulk delete | 12.3 s (12.1 to 14.2) | 9.9 s (9.8 to 10.3) |
| pt-archiver, bulk delete, date index | 10.6 s (10.0 to 11.0) | 8.6 s (8.5 to 8.8) |
| pt-archiver, bulk delete, date index, 4 processes | 3.0 s (2.9 to 3.2) | 2.7 s (2.5 to 2.7) |
| tp-archiver, default options (Parquet) | 6.2 s (6.1 to 6.4) | 4.8 s (4.7 to 4.8) |
| tp-archiver, JSON lines | 6.4 s (6.1 to 6.7) | 4.8 s (4.7 to 4.8) |
| tp-archiver, JSON lines, 4 workers | 6.2 s (6.1 to 6.2) | 4.8 s (4.6 to 4.8) |
| tp-archiver, JSON lines, date index | 8.1 s (8.0 to 8.2) | 7.1 s (6.9 to 7.2) |
| tp-archiver, JSON lines, date index, 4 workers | 8.6 s (8.2 to 8.8) | 7.0 s (6.8 to 7.0) |

## Splitting tp-archiver by date range

Is tp-archiver's single reader the reason that it was about half as fast as four
pt-archiver processes on spread-out rows? To find out, four `tp-archiver run` commands with
one worker each were started at once, on the same four date ranges as the pt-archiver
processes. Everything in a column ran on one machine. These are not the machines of the
tables above, so the times differ from those.

| Job and setup | 1 GB | 2 GB |
|---|---|---|
| **Purge, 1% spread out** | | |
| pt-archiver, bulk delete, date index | 9.2 s (9.2 to 9.5) | 12.1 s (11.8 to 15.0) |
| pt-archiver, bulk delete, date index, 4 processes | 3.5 s (3.5 to 3.6) | 4.0 s (3.1 to 5.1) |
| tp-archiver, date index | 7.5 s (7.3 to 7.6) | 9.9 s (8.9 to 10.9) |
| tp-archiver, date index, 4 workers | 7.3 s (7.3 to 7.5) | 10.8 s (8.8 to 11.2) |
| tp-archiver, date index, 4 split jobs | 3.1 s (3.1 to 3.1) | 2.8 s (2.7 to 3.6) |
| tp-archiver, default options | 6.3 s (6.2 to 6.3) | 5.7 s (4.7 to 9.5) |
| tp-archiver, 4 workers | 6.5 s (6.3 to 6.8) | 5.4 s (4.9 to 5.4) |
| tp-archiver, 4 split jobs | 7.0 s (6.9 to 7.0) | 5.4 s (5.1 to 6.6) |
| **Archive, 1% spread out** | | |
| pt-archiver, bulk delete, date index | 9.4 s (9.3 to 9.7) | 12.2 s (11.7 to 13.6) |
| pt-archiver, bulk delete, date index, 4 processes | 3.6 s (3.5 to 3.6) | 7.0 s (4.2 to 10.5) |
| tp-archiver, JSON lines, date index | 7.6 s (7.3 to 7.6) | 12.1 s (9.9 to 12.7) |
| tp-archiver, JSON lines, date index, 4 workers | 7.4 s (7.4 to 7.5) | 9.9 s (9.8 to 16.4) |
| tp-archiver, JSON lines, date index, 4 split jobs | 3.1 s (3.1 to 3.2) | 3.4 s (3.0 to 5.1) |
| tp-archiver, JSON lines | 5.8 s (5.8 to 5.9) | 7.5 s (7.3 to 7.9) |
| tp-archiver, JSON lines, 4 workers | 5.9 s (5.9 to 5.9) | 5.7 s (5.1 to 5.8) |
| tp-archiver, JSON lines, 4 split jobs | 6.5 s (6.5 to 6.7) | 6.2 s (5.7 to 6.8) |
| **Purge, oldest 10%** | | |
| pt-archiver, bulk delete, date index | 12.5 s (12.2 to 12.6) | 15.2 s (12.8 to 19.7) |
| pt-archiver, bulk delete, date index, 4 processes | 6.7 s (6.7 to 6.8) | 5.8 s (5.4 to 8.3) |
| tp-archiver, date index | 8.9 s (8.8 to 8.9) | 10.9 s (10.9 to 20.1) |
| tp-archiver, date index, 4 workers | 5.4 s (5.4 to 5.8) | 6.5 s (5.6 to 7.9) |
| tp-archiver, date index, 4 split jobs | 5.0 s (5.0 to 5.4) | 5.6 s (5.4 to 8.1) |
| tp-archiver, default options | 13.5 s (13.4 to 13.5) | 13.8 s (13.7 to 15.8) |
| tp-archiver, 4 workers | 11.2 s (11.1 to 11.4) | 11.7 s (10.7 to 12.3) |
| tp-archiver, 4 split jobs | 11.5 s (11.5 to 11.5) | 12.5 s (12.1 to 12.9) |
| **Archive, oldest 10%** | | |
| pt-archiver, bulk delete, date index | 15.9 s (15.8 to 15.9) | 15.4 s (14.4 to 15.6) |
| pt-archiver, bulk delete, date index, 4 processes | 9.2 s (9.2 to 9.8) | 8.6 s (6.9 to 9.7) |
| tp-archiver, JSON lines, date index | 11.2 s (11.0 to 11.2) | 12.1 s (11.6 to 12.1) |
| tp-archiver, JSON lines, date index, 4 workers | 6.6 s (6.6 to 6.7) | 6.2 s (6.0 to 7.0) |
| tp-archiver, JSON lines, date index, 4 split jobs | 6.6 s (6.6 to 6.9) | 6.8 s (6.1 to 7.9) |
| tp-archiver, JSON lines | 15.6 s (15.6 to 15.6) | 17.4 s (14.7 to 23.3) |
| tp-archiver, JSON lines, 4 workers | 12.4 s (12.4 to 12.6) | 11.8 s (11.0 to 11.8) |
| tp-archiver, JSON lines, 4 split jobs | 12.8 s (12.6 to 12.9) | 12.6 s (12.3 to 14.1) |

All 192 runs finished, and none lost, duplicated or wrongly deleted a row.

- **On the date index, the single reader is very likely the reason.** On spread-out rows, four
  workers with one reader were hardly faster than one worker, apart from the noisy 2 GB archive.
  Four jobs with a reader each were 2.3 to 3.8 times as fast as four workers, comparing
  medians, and every split run beat every run with four workers. Both read the same rows
  and about the same amount from disk.
- **That closes the gap.** With 1 GB, every split run beat every run of four pt-archiver
  processes, by about 0.4 s comparing medians. With 2 GB the medians were lower too, but the
  ranges overlap, so that run only shows that tp-archiver is no slower.
- **On the default key walk, splitting by date did not help.** Every job then walks the
  whole table and skips the rows of the others: InnoDB read about 29 million rows instead
  of 9 million. This does not show whether readers on separate key ranges would help. The
  key walk also reads about 1,350 MB from disk, against 720 MB for the date index, which
  may be why it stays behind.
- **For old rows stored together, the reader matters little.** With the date index, four
  workers were already 1.6 to 2 times as fast as one, and split jobs were about level with
  them.
- **What this does not separate:** split jobs also have their own processes and connections.
  Time spent reading was not measured on its own.
- **The 2 GB machine was much noisier.** The same setup took 4.2 s in one run and 10.5 s in
  another. Differences between the two columns say nothing about memory.

## Several readers

Archiving 1% spread-out rows as JSON lines with 1 GB, when `readers` was added and before the
changes in the next section. These setups ran on one machine, not that of any other table
here, so do not compare the times with those.

| Setup | Total |
|---|---|
| pt-archiver, bulk delete, date index, 4 processes | 3.8 s (3.7 to 4.0) |
| tp-archiver, date index | 7.8 s (7.5 to 8.1) |
| tp-archiver, date index, 4 workers | 7.5 s (7.4 to 7.6) |
| tp-archiver, date index, 4 workers, 4 readers | 4.7 s (4.3 to 4.9) |

The other jobs and 128 MB are in the
[pull request that added `readers`](https://github.com/tupora/tp-archiver/pull/2).

## Reading less and using less memory

Three changes were compared with the version before them, which already had `readers`. Both
versions ran on the same machine in the same benchmark:

- Purges with `order_by` read only the key and the date, not whole rows.
- Rows are dropped as soon as they are encoded, and the stored file is checked without
  loading it.
- Parquet is compressed in small pages by a shared encoder.

### Purge times

Medians of eight runs, going through the setups in both directions. All setups have one
reader. Compare only within a column pair, because each memory size had its own machine. This
benchmark was not balanced: "after" always had the faster [table layout](#the-order-of-the-runs).
Gains of less than 10% with 1 GB, and of up to about 20% with 128 MB, may come from that. For
old rows with one worker and 1 GB, a balanced benchmark showed 2% instead of 8%.

| Job and setup | 1 GB, before | 1 GB, after | 128 MB, before | 128 MB, after |
|---|---|---|---|---|
| **Purge, oldest 10%** | | | | |
| date index | 9.6 s (9.4 to 9.7) | 8.8 s (8.8 to 9.0) | 8.1 s (7.8 to 10.5) | 8.0 s (7.6 to 8.4) |
| date index, 4 workers | 5.9 s (5.8 to 6.1) | 4.9 s (4.8 to 5.3) | 7.6 s (7.4 to 9.2) | 7.5 s (6.6 to 8.7) |
| default options | 13.9 s (13.8 to 14.4) | 13.6 s (13.0 to 14.3) | 12.0 s (10.6 to 16.6) | 11.1 s (8.4 to 14.6) |
| **Purge, 1% spread out** | | | | |
| date index | 7.5 s (7.3 to 7.8) | 8.5 s (8.4 to 8.7) | 23.3 s (21.3 to 23.7) | 13.3 s (12.9 to 17.4) |
| date index, 4 workers | 7.5 s (7.2 to 8.1) | 3.1 s (3.0 to 3.2) | 17.4 s (16.5 to 18.2) | 13.6 s (13.4 to 14.0) |
| default options | 6.1 s (5.9 to 6.5) | 5.9 s (5.7 to 6.1) | 8.3 s (7.9 to 9.0) | 8.0 s (7.5 to 8.4) |

- **With 1 GB, workers now help with spread-out rows,** because the deletes load the rows, and
  they run in parallel. Before, the reader loaded them one after the other. With 128 MB, four
  workers were no faster than one there.
- **One setup got slower.** With 1 GB, one worker on the date index took 13% longer for
  spread-out rows. The reader used to load the rows ahead of the delete, and no longer did.
  This has been [fixed since](#loading-rows-ahead-with-one-worker).
- **Without `order_by`, purges still read whole rows.** Reading only the key was tried and
  was far slower for spread-out rows: 17 s instead of 6 s with 1 GB, and 71 s instead of 8 s
  with 128 MB. MySQL's plans show that it can then prefer the date index and sort the keys,
  so the table is no longer read in order before the deletes.

### Loading rows ahead with one worker

Purges with `order_by` that read only the index leave it to the deletes to load the rows. With
one worker that happens one row after the other. Timing the steps of the spread-out purge with
1 GB on a slow machine showed it, in eight runs each: reading took 5 to 11 s and deleting 18 to
44 s. With whole rows, reading took 17 to 28 s and deleting 5 to 10 s, at the same time.

So while one worker deletes a chunk, a second connection now reads half of its rows by key,
starting from the other end. It does this only when it can help:

- with one worker, because several already load rows at the same time;
- when the keys are integers and at least 100 apart on average, because rows that are stored
  together share pages. For the oldest 10%, loading them ahead made the purge slower. Keys with
  gaps, such as Snowflake IDs, look spread out even if their rows are neighbours, so those are
  still loaded ahead;
- when MySQL's buffer pool has at least 256 MB. With 128 MB there was no clear gain: 22.8 s
  against 20.9 s in one benchmark, and 19 s against 14 to 22 s in another.

Medians of eight runs. "Whole rows" is the version from before the changes above, "keys only" the
one after them, and "now" loads rows ahead. Compare only within a group of columns.

| Job and setup | 1 GB, whole rows | 1 GB, keys only | 1 GB, now | 256 MB, whole rows | 256 MB, keys only | 256 MB, now |
|---|---|---|---|---|---|---|
| **Purge, oldest 10%** | | | | | | |
| date index | 6.4 s (5.9 to 6.9) | 6.3 s (6.1 to 7.0) | 6.2 s (6.0 to 7.7) | 8.2 s (7.5 to 8.9) | 8.2 s (7.5 to 8.4) | 8.2 s (7.9 to 8.9) |
| date index, 4 workers | | 3.2 s (3.0 to 3.4) | 3.3 s (3.1 to 5.3) | | 4.4 s (4.2 to 4.6) | 4.4 s (4.2 to 4.6) |
| default options | | 11.3 s (10.8 to 12.7) | 11.2 s (10.7 to 11.5) | | 12.4 s (12.0 to 13.4) | 12.3 s (12.0 to 12.6) |
| default options, 4 workers | | 9.3 s (8.3 to 9.8) | 9.8 s (8.9 to 10.2) | | 11.5 s (10.6 to 11.6) | 11.5 s (10.7 to 11.7) |
| **Purge, 1% spread out** | | | | | | |
| date index | 8.1 s (8.0 to 8.3) | 8.0 s (7.8 to 8.3) | 5.2 s (5.1 to 5.6) | 13.8 s (13.1 to 14.6) | 14.2 s (13.8 to 14.7) | 11.6 s (11.4 to 11.7) |
| date index, 4 workers | | 3.0 s (3.0 to 3.2) | 3.0 s (3.0 to 3.1) | | 10.8 s (10.5 to 11.2) | 10.6 s (10.1 to 11.2) |
| default options | | 6.2 s (6.0 to 6.9) | 6.2 s (6.0 to 7.2) | | 7.7 s (7.4 to 8.4) | 7.7 s (7.5 to 9.0) |
| default options, 4 workers | | 6.1 s (6.0 to 6.2) | 6.1 s (5.9 to 6.2) | | 7.6 s (7.4 to 8.2) | 7.6 s (7.3 to 8.1) |

- **One worker on spread-out rows now takes 35% less time than with keys only at 1 GB,** and 19%
  less at 256 MB. The slowest run beat the fastest one of both earlier versions.
- **Three other benchmarks showed smaller gains,** with eight runs each: 26% and 32% at 1 GB, and
  10% at 256 MB. In the last one it took 8.7 s, against 9.6 s with keys only and 8.9 s with whole
  rows. In all three, keys only had the slower table layout (see below) more often or always, so
  the real gains may be a few percent smaller.
- **The other setups send the same queries as before,** apart from one at the start with one
  worker and `order_by`. The ranges of their times overlap.
- **With 128 MB there is no clear change,** because rows are not loaded ahead there. Both
  versions mostly took either about 18 s or about 25 s for the spread-out rows. In 16 runs each,
  the slow case came up 7 times before and 8 times now, and the means were 21.1 and 21.4 s. In an
  earlier benchmark with eight runs each they were 19.0 and 21.8 s.
- **How much was lost before varies between benchmarks.** Of seven with 1 GB, three had a loss of
  13 to 17%. The other four, including this one, had none.
- **This benchmark was balanced:** every setup had both [table layouts](#the-order-of-the-runs)
  equally often.
- **Not tested:** keys that are not integers, which are never loaded ahead, other chunk sizes,
  and a key that is not the primary key, where loading ahead may not help.

### Against four pt-archiver processes, with 1 GB

Three benchmarks. The first two have three runs each. In the purges of the first,
pt-archiver always had the slower [table layout](#the-order-of-the-runs) and tp-archiver the
faster one. The third is balanced and has eight runs each. The first did not have the change to
Parquet yet, and the third left Parquet out. tp-archiver used the date index and four workers.

| Job | Setup | First | Second | Third, balanced | Memory |
|---|---|---|---|---|---|
| Purge, oldest 10% | pt-archiver, 4 processes | 4.3 s (4.2 to 4.8) | 4.2 s (4.2 to 4.2) | 4.3 s (4.0 to 4.5) | 131 MB |
| | tp-archiver | 3.1 s (3.0 to 3.4) | 3.0 s (3.0 to 3.2) | 3.3 s (2.9 to 3.5) | 30 MB |
| | tp-archiver, 4 readers | 2.8 s (2.8 to 3.6) | 2.9 s (2.8 to 3.0) | 3.0 s (2.8 to 3.1) | 31 MB |
| Purge, 1% spread out | pt-archiver, 4 processes | 3.0 s (2.9 to 3.2) | 1.8 s (1.7 to 1.9) | 2.7 s (2.5 to 3.1) | 131 MB |
| | tp-archiver | 3.0 s (3.0 to 3.0) | 1.4 s (1.4 to 1.7) | 2.7 s (2.5 to 3.0) | 29 MB |
| | tp-archiver, 4 readers | 2.8 s (2.5 to 2.9) | 1.5 s (1.5 to 1.6) | 2.5 s (2.5 to 2.9) | 30 MB |
| Archive, oldest 10% | pt-archiver, 4 processes | 5.2 s (5.2 to 5.3) | 5.3 s (5.1 to 5.5) | 5.3 s (4.9 to 5.7) | 131 MB |
| | tp-archiver, JSON lines, 4 readers | 4.2 s (4.2 to 4.6) | 4.1 s (3.9 to 4.1) | 4.5 s (4.3 to 4.8) | 39 MB |
| | tp-archiver, Parquet, 4 readers | | 4.1 s (4.0 to 4.2) | | 68 MB |
| Archive, 1% spread out | pt-archiver, 4 processes | 3.0 s (3.0 to 3.1) | 1.9 s (1.9 to 1.9) | 2.8 s (2.7 to 2.9) | 131 MB |
| | tp-archiver, JSON lines, 4 readers | 3.5 s (3.5 to 3.8) | 1.7 s (1.7 to 1.7) | 3.4 s (3.3 to 3.4) | 34 MB |
| | tp-archiver, Parquet, 4 readers | | 1.8 s (1.8 to 1.9) | | 61 MB |

Memory is the highest resident memory of the tool in the second benchmark, added up over its
processes. Memory that processes share is counted more than once.

### Memory

| Archive, oldest 10%, 1 GB | Before | After |
|---|---|---|
| Parquet, default options | 218 MB | 52 MB |
| Parquet, date index, 4 workers, 4 readers | 219 MB | 68 MB |
| JSON lines, date index, 4 workers, 4 readers | 42 MB | 39 MB |

Purges used about 30 MB before and after. The Parquet files have the same size as before for
this table. With 20 kB of text in each row they were 1.4% larger in a separate test.

All 592 runs behind the rest of this section finished, and none lost, duplicated or wrongly
deleted a row. Neither did any of the 1,280 runs behind the part about loading rows ahead, or of
the 130 in the third benchmark against pt-archiver.

### The order of the runs

Every run deletes rows from the same table, and they are put back afterwards. That makes the
table alternate between two layouts. With 1 GB, purges of the oldest 10% through the date index
read about 250 MB on one of them and 290 MB on the other.

- **One layout is slower.** With 256 MB or more, purges of the oldest 10% took 3 to 5% longer on
  it on average, and those of spread-out rows 2 to 4%. With 128 MB it was up to 25% for old rows
  ([run](https://github.com/tupora/tp-archiver/actions/runs/52575890415)), and the times of
  spread-out rows varied too much to tell.
- **Most benchmarks here did not account for it.** Three runs cannot be split evenly between two
  layouts. With an even number of setups, each one even got the same layout every time. That was
  the case for the split jobs, [several readers](#several-readers) and the
  [purge times](#purge-times) above.
- **The workflow now does.** Every setup runs twice in a row, which gives it both layouts, and
  every second pair runs in the opposite order. For old and for spread-out rows, the first four
  purges do not count, because they differ from later ones. The third benchmark above left out
  only the first.

## Why the date index was slower for spread-out rows

A second experiment repeated the 1% purge through the date index, changing one thing at a
time, with three runs each. It ran tp-archiver's code inside a test, which was slower than
the real command (30 to 33 s against 25 s), so compare the rows only with each other.

| Variant | Time, all runs | Read from disk, all runs |
|---|---|---|
| Read the next chunk while deleting (tp-archiver) | 30.1, 32.9, 33.2 s | 2594 to 2615 MB |
| Read and delete in turn | 20.2, 20.2, 26.0 s | 1201 to 1669 MB |
| Read while deleting, by date range instead of by key | 33.1, 33.8, 35.2 s | 2621 to 2724 MB |
| Read while deleting, reader at READ UNCOMMITTED | 30.2, 32.5, 33.9 s | 2573 to 2615 MB |
| Read while deleting, 1 GB buffer pool | 8.3, 8.8, 8.8 s | 700 to 759 MB |
| Read and delete in turn, 1 GB buffer pool | 10.8, 11.7, 11.7 s | 700 to 759 MB |
| pt-archiver, bulk delete | 19.8, 20.3, 31.2 s | 1098 to 2026 MB |

- **Reading during the delete triggers it.** The way rows are deleted and the reader's
  snapshot make no real difference.
- **The extra reads are pages being loaded again,** by the delete and by MySQL's background
  removal of deleted rows. The reader itself hardly reads more. Why the pages leave memory
  so early was not measured.
- **It depends on memory.** With 1 GB, enough for the 700 MB or so that this job touches,
  the extra reads are gone and reading while deleting is the faster way. The
  [sizes in between](#how-much-memory-is-enough) were tested separately.
- **It is not the only trigger.** pt-archiver does one thing at a time, and one of its
  three runs was hit as well.

To avoid it, leave `order_by` out when the matching rows are spread out. That is the
default, and it purged the same rows in 9.6 s.

### How much memory is enough

A third experiment ran the same purge at eight buffer pool sizes, three times each and in
shuffled order.

| Buffer pool | Read while deleting: time | Read | In turn: time | Read |
|---|---|---|---|---|
| 128 MB | 22.4 to 22.9 s | 2141 to 2208 MB | 20.9 to 21.7 s | 1224 to 1379 MB |
| 256 MB | 13.4 to 14.2 s | 891 to 940 MB | 15.2 to 16.2 s | 867 to 942 MB |
| 384 MB | 11.4 to 12.2 s | 796 to 860 MB | 13.1 to 14.0 s | 801 to 870 MB |
| 512 MB | 10.5 to 10.9 s | 806 to 809 MB | 11.5 to 11.9 s | 746 to 748 MB |
| 640 MB | 8.1 to 8.3 s | 711 to 713 MB | 10.1 to 10.2 s | 713 to 714 MB |
| 768 MB | 7.3 to 8.2 s | 699 to 761 MB | 8.9 to 9.4 s | 760 to 761 MB |
| 896 MB | 7.1 to 7.2 s | 699 to 760 MB | 8.3 to 8.9 s | 699 to 760 MB |
| 1024 MB | 7.2 to 7.4 s | 760 MB | 8.2 to 8.9 s | 699 MB |

- **The slowdown ends somewhere between 128 and 256 MB.** From 256 MB up, reading while
  deleting was faster in every run, by 9 to 19% on average. The real tp-archiver command
  was within about 3% of it at every size, on average.
- **The extra reads at 128 MB came back, the lost time mostly did not.** Reading while
  deleting took about 1 s longer here, against about 10 s in the experiment above. Why is
  not known; the two ran on different CI machines.
- **This is not a rule for other tables.** One table, one share of matching rows, one chunk
  size and one worker were tested.

## Limits

- One table shape and an idle server. Every run of the benchmark had its own machine. Except
  for the comparison with four pt-archiver processes, which was run three times, each table
  comes from one run for each memory size.
- The server was on the same machine. With a slower network, every statement costs more,
  which should hurt setups that send one per row.
- For spread-out rows, four pt-archiver processes were tried only on the date index, not on
  separate key ranges, which may be faster. Those rows do not compare the best of each.
  The same goes for splitting tp-archiver's key walk.
- Only the benchmarks marked as balanced gave every setup both
  [table layouts](#the-order-of-the-runs) equally often. Do not rely on differences of a few
  percent in the others.
- Only one chunk size was tried. Larger chunks may favour either tool.
- Crashes, replication lag, uploads to S3 and archiving into another table were not tested.
- This project is ours, not Percona's. To repeat the measurements, start the **Benchmark
  against pt-archiver** workflow by hand and choose the `memory` size. It makes four runs of
  each setup, and `repetitions` has to be a multiple of 4. With every setup, it should take 2 to
  2 and a half hours with 1 GB and about 4 and a half hours with 128 MB. These are estimates;
  `strategies` limits it to some of the setups. It leaves the raw results and pt-archiver's exact
  commands as an artifact.

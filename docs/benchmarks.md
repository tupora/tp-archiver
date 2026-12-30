# Scan benchmarks

How long does it take to find the rows to archive by walking the primary key, and by
walking an index on the date column with `order_by`?

## Conclusions

- **Old rows stored together: `order_by` wins.** It read the rows in 1.1 s, against 4.1 s
  for the default key walk, and finished a whole purge in 12.1 s, against 18.6 s.
- **Matching rows spread out: it depends on how many match.** `order_by` won at 0.1%
  (0.8 s against 3.8 s) and lost at 1% (7.3 s against 3.8 s) and 10% (71.9 s against
  3.8 s). The break-even point on this machine is between 0.1% and 1%.
- **`scan_window` keeps queries short.** The slowest read was 0.12 s with it and 3.59 s
  without it. It added no measurable read time here, with one exception: at 0.1% with the
  date index present it took 3.8 s against 0.8 s. MySQL used the date index by itself there,
  but finding the windows still walks every key. In [a later benchmark](#limits) it added 12 to
  33% for spread-out rows.

The default key walk (with `scan_window`) reads the whole table whatever matches, so its
time grows with the table. `order_by` reads only the matching range, but when those rows
are spread out it may load a different page for each. At 10% it read 7,182 MB from a
table of 1,223 MB, so pages were loaded more than once.

The key walk without a window is here for reference only, because the tool always uses
one. When the old rows were stored together it scanned the rows after the last match
twice: once to fill the last chunk, and once to find that nothing was left. That is why
it took 7.6 s against 4.1 s.

## Method

- MySQL 8.4.13 on a GitHub Actions runner with 4 CPUs, 28 December 2026.
- 5,000,000 rows: 1,223 MB of rows and 205 MB of secondary indexes. The buffer pool is
  128 MB, so the table does not fit in memory. The binary log is off.
- Chunks of 1,000 rows and one worker.
- `created_at` grows with the key. `updated_at` is unrelated to the key.
- MySQL is restarted before every run, so each starts with an empty buffer pool.
- Three runs each. Totals are medians, with the fastest and slowest run in brackets. The
  slowest read is over all three; the columns after it are from the median run.
- Every read run is checked to return exactly the expected rows, each once.

"Index hidden" means that the optimizer may not use the date indexes, as if they did not
exist. "Rows sorted" above zero means that MySQL chose the date index by itself.

## Reads

### Oldest rows first, 10% match

| Strategy | Total | Slowest read | Read from disk | Rows sorted |
|---|---|---|---|---|
| Key walk, index hidden | 7.6 s (7.6 to 7.6) | 3.58 s | 2313 MB | 0 |
| Key walk + `scan_window`, index hidden | 4.1 s (4.1 to 4.2) | 0.07 s | 1226 MB | 0 |
| Key walk, index present | 7.6 s (7.6 to 7.6) | 3.59 s | 2313 MB | 0 |
| Key walk + `scan_window`, index present | 4.2 s (4.2 to 4.2) | 0.07 s | 1229 MB | 0 |
| `order_by` | 1.1 s (1.0 to 1.1) | 0.01 s | 132 MB | 0 |

### Spread out, 0.1% match

| Strategy | Total | Slowest read | Read from disk | Rows sorted |
|---|---|---|---|---|
| Key walk, index hidden | 3.7 s (3.7 to 3.8) | 0.85 s | 1223 MB | 0 |
| Key walk + `scan_window`, index hidden | 3.8 s (3.7 to 3.8) | 0.07 s | 1226 MB | 0 |
| Key walk, index present | 0.8 s (0.8 to 0.8) | 0.78 s | 77 MB | 4897 |
| Key walk + `scan_window`, index present | 3.8 s (3.7 to 3.8) | 0.07 s | 1227 MB | 4897 |
| `order_by` | 0.8 s (0.8 to 0.8) | 0.21 s | 77 MB | 0 |

### Spread out, 1% match

| Strategy | Total | Slowest read | Read from disk | Rows sorted |
|---|---|---|---|---|
| Key walk, index hidden | 3.8 s (3.7 to 3.8) | 0.11 s | 1225 MB | 0 |
| Key walk + `scan_window`, index hidden | 3.8 s (3.8 to 3.8) | 0.06 s | 1227 MB | 0 |
| Key walk, index present | 3.8 s (3.7 to 3.8) | 0.11 s | 1228 MB | 0 |
| Key walk + `scan_window`, index present | 3.8 s (3.8 to 3.8) | 0.07 s | 1229 MB | 0 |
| `order_by` | 7.3 s (6.8 to 7.5) | 0.34 s | 727 MB | 0 |

### Spread out, 10% match

| Strategy | Total | Slowest read | Read from disk | Rows sorted |
|---|---|---|---|---|
| Key walk, index hidden | 3.8 s (3.7 to 3.8) | 0.04 s | 1225 MB | 0 |
| Key walk + `scan_window`, index hidden | 3.8 s (3.8 to 3.8) | 0.12 s | 1226 MB | 0 |
| Key walk, index present | 3.8 s (3.8 to 3.8) | 0.05 s | 1228 MB | 0 |
| Key walk + `scan_window`, index present | 3.8 s (3.8 to 3.8) | 0.05 s | 1228 MB | 0 |
| `order_by` | 71.9 s (69.5 to 72.1) | 0.34 s | 7182 MB | 0 |

## Purges

These include reading, deleting and committing every chunk. Both date indexes exist and
are maintained in every run, even when hidden from the optimizer. A table without them
would delete faster.

| Rows | Strategy | Total |
|---|---|---|
| Oldest rows first, 10% match | Key walk, index hidden | 20.0 s (16.6 to 20.6) |
| | Key walk + `scan_window`, index hidden | 18.6 s (18.1 to 23.0) |
| | `order_by` | 12.1 s (11.6 to 12.2) |
| Spread out, 1% match | Key walk, index hidden | 12.6 s (8.3 to 13.2) |
| | Key walk + `scan_window`, index hidden | 10.0 s (8.6 to 10.3) |
| | `order_by` | 20.6 s (20.5 to 21.1) |

The key walk's purge times vary too much between runs to say whether `scan_window` helps
or hurts there.

These purges read whole rows. Since then, purges with `order_by` read only the key and
`order_by` columns, which the index on the date holds. That made them
[faster](pt-archiver-comparison.md#reading-less-and-using-less-memory) for spread-out rows with
128 MB, and for four workers with 1 GB.

## Limits

- One machine, one table shape and one run of the benchmark. The break-even point moves
  with disk speed, row size and memory.
- A table that fits in the buffer pool was not measured here. The
  [comparison with pt-archiver](pt-archiver-comparison.md#with-more-memory) includes whole
  purges with 2 GB: `order_by` cost less than with 128 MB, but was still slower than the
  key walk for 1% spread out.
- `where` was a single range on the date column. Other conditions are checked row by row,
  so `order_by` also reads the rows in the range that fail them, again on every run.
- Purges were measured for two of the four cases.
- In the purges above, `order_by` always had the faster of
  [two table layouts](pt-archiver-comparison.md#the-order-of-the-runs). A
  [balanced repeat](https://github.com/tupora/tp-archiver/actions/runs/52575890415) with a later
  version, on a slower machine, led to the same conclusions about `order_by`. For old rows its
  purges took 17.3 s, against 30.3 s for the default key walk. For 1% spread out they took
  30.6 s, against 14.0 s.
- In that repeat, `scan_window` did cost read time when the rows were spread out: 12 to 33%,
  apart from the exception above. Why it cost nothing in the first benchmark was not examined.
- No other traffic, replicas or uploads were involved.

## Running it again

Start the **Benchmark** workflow by hand in GitHub Actions. It takes about 50 minutes of
runner time and leaves the raw results as an artifact. It now makes four runs of each purge,
in an order that gives every strategy both table layouts.

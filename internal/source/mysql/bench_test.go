package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
)

const (
	benchTable = "tp_bench"
	benchChunk = 1000
	benchReps  = 3               // of the reads
	benchPairs = 2               // of runs, for the purges; see runOrder
	benchLimit = 5 * time.Minute // for one run
)

// A scenario is a table layout and a share of rows to archive.
//
// created_at grows with the key, as in an append-only table, so the matching
// rows are the first ones in key order. updated_at is unrelated to the key, so
// the matching rows are spread over the whole table.
type benchScenario struct {
	Name     string
	Column   string
	PerMille int  // share of the rows that match
	Purge    bool // also measure a complete purge, including deletes
}

var benchScenarios = []benchScenario{
	{"oldest rows first, 10% match", "created_at", 100, true},
	{"spread out, 0.1% match", "updated_at", 1, false},
	{"spread out, 1% match", "updated_at", 10, true},
	{"spread out, 10% match", "updated_at", 100, false},
}

type benchStrategy struct {
	Name    string
	OrderBy bool
	Window  int
	// Index says whether the optimizer may use the index on the date column.
	// A hidden index is not used, but deletes still have to maintain it.
	Index bool
	Purge bool
}

var benchStrategies = []benchStrategy{
	{"key walk, index hidden", false, 0, false, true},
	{"key walk + scan_window, index hidden", false, 50000, false, true},
	{"key walk, index present", false, 0, true, false},
	{"key walk + scan_window, index present", false, 50000, true, false},
	{"order_by", true, 0, true, true},
}

type benchResult struct {
	Kind     string  `json:"kind"` // read or purge
	Scenario string  `json:"scenario"`
	Strategy string  `json:"strategy"`
	Rep      int     `json:"rep"`
	Seconds  float64 `json:"seconds"`
	Slowest  float64 `json:"slowest_read_seconds,omitempty"` // measured for kind read only
	Rows     int64   `json:"rows"`
	Expected int64   `json:"expected_rows"`
	RowsRead int64   `json:"innodb_rows_read"`
	MBRead   float64 `json:"innodb_mb_read"`
	// Sorted is zero when every read walked an index in order. Otherwise the
	// optimizer used another index and sorted what it found.
	Sorted   int64  `json:"rows_sorted"`
	TimedOut bool   `json:"timed_out"`
	Plan     string `json:"mid_run_plan,omitempty"`
}

// TestBenchmarkScans compares the ways of finding eligible rows on a large
// table. It needs TP_BENCH_MYSQL_DSN and a server that comes back by itself
// after SHUTDOWN, because every run starts with a cold buffer pool. See
// .github/workflows/benchmark.yml.
func TestBenchmarkScans(t *testing.T) {
	dsn := os.Getenv("TP_BENCH_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_BENCH_MYSQL_DSN is not set")
	}
	n, err := strconv.Atoi(os.Getenv("TP_BENCH_ROWS"))
	if err != nil {
		t.Fatalf("TP_BENCH_ROWS: %v", err)
	}
	b := &bench{T: t, dsn: dsn, rows: n, want: map[string]benchWant{}}
	b.db = b.waitForServer(0)
	b.load()

	for rep := 1; rep <= benchReps; rep++ {
		for _, sc := range benchScenarios {
			for i := range benchStrategies {
				if b.outOfTime() {
					return
				}
				// Start each repetition with a different strategy, so that
				// drift on the machine favours none of them every time.
				b.run("read", sc, benchStrategies[(i+rep-1)%len(benchStrategies)], rep)
			}
		}
	}

	purges := slices.DeleteFunc(slices.Clone(benchStrategies), func(st benchStrategy) bool { return !st.Purge })
	scenarios := slices.DeleteFunc(slices.Clone(benchScenarios), func(sc benchScenario) bool { return !sc.Purge })
	for _, sc := range scenarios {
		for rep := 1; rep <= benchWarmUps; rep++ {
			if b.outOfTime() {
				return
			}
			b.run("purge", sc, benchStrategy{Name: benchWarmUp, OrderBy: true, Index: true}, rep)
		}
	}
	for pair := range benchPairs {
		for _, sc := range scenarios {
			for i, st := range runOrder(purges, pair) {
				if i%2 == 0 && b.outOfTime() {
					return
				}
				b.run("purge", sc, st, 2*pair+1+i%2)
			}
		}
	}
}

// The first purges of a freshly loaded table read less or more from disk than
// later ones. They have a name that no strategy has, so the reports leave them out.
const (
	benchWarmUp  = "warm-up, not counted"
	benchWarmUps = 4 // for each scenario
)

// runOrder returns the order in which to run strategies that delete rows.
//
// Deleting rows and restoring them makes the table alternate between two
// layouts, and purges took up to 22% longer on one of them. Two runs in a row
// get one of each, whatever ran or was skipped before them. Every second pair
// runs in the opposite order. With an even number of pairs, steady drift on the
// machine does not favour a strategy either.
func runOrder[S any](strategies []S, pair int) []S {
	var order []S
	for _, st := range strategies {
		order = append(order, st, st)
	}
	if pair%2 == 1 {
		slices.Reverse(order)
	}
	return order
}

// TestRunOrder follows the layout of the table through a benchmark. A strategy
// that times out is skipped from then on, as in run.
func TestRunOrder(t *testing.T) {
	strategies := []int{0, 1, 2, 3, 4, 5}
	for n := 1; n <= len(strategies); n++ {
		for slow := range n + 1 { // n means that none times out
			ran, layouts, places := 0, make([][2]int, n), make([]int, n)
			for pair := range 4 {
				for place, st := range runOrder(strategies[:n], pair) {
					places[st] += place
					if st == slow && layouts[st] != [2]int{} {
						continue
					}
					layouts[st][ran%2]++
					ran++
				}
			}
			for st := range n {
				if st != slow && layouts[st] != [2]int{4, 4} {
					t.Errorf("%d strategies, %d times out: %d saw the layouts %v times", n, slow, st, layouts[st])
				}
				if places[st] != places[0] {
					t.Errorf("%d strategies: %d and 0 did not run equally early", n, st)
				}
			}
		}
	}
}

type bench struct {
	*testing.T
	dsn     string
	rows    int
	db      *sql.DB
	info    string
	want    map[string]benchWant // by scenario
	results []benchResult
}

// benchWant identifies the rows that a scenario must return.
type benchWant struct {
	count int64
	idSum uint64
}

func (b *bench) exec(q string) {
	b.Helper()
	if _, err := b.db.ExecContext(context.Background(), q); err != nil {
		b.Fatalf("%s: %v", q, err)
	}
}

func (b *bench) scan(q string, dest ...any) {
	b.Helper()
	if err := b.db.QueryRowContext(context.Background(), q).Scan(dest...); err != nil {
		b.Fatalf("%s: %v", q, err)
	}
}

// status reads one numeric server counter. The table global_status leaves out
// the Com_ counters.
func (b *bench) status(name string) int64 {
	b.Helper()
	var v int64
	b.scan("SHOW GLOBAL STATUS WHERE Variable_name = '"+name+"'", new(string), &v)
	return v
}

// waitForServer connects to a server that was started less than maxUptime
// before this call. Zero accepts any server.
func (b *bench) waitForServer(maxUptime time.Duration) *sql.DB {
	b.Helper()
	start := time.Now()
	for time.Since(start) < 5*time.Minute {
		db, err := connect(context.Background(), b.dsn)
		if err == nil {
			var uptime float64
			err = db.QueryRow("SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'").Scan(&uptime)
			if err == nil && (maxUptime == 0 || uptime <= (maxUptime+time.Since(start)).Seconds()) {
				return db
			}
			db.Close()
		}
		time.Sleep(200 * time.Millisecond)
	}
	b.Fatal("the server did not come back")
	return nil
}

// restart empties the buffer pool and finishes background work.
func (b *bench) restart() {
	b.Helper()
	time.Sleep(3 * time.Second) // lets the old server's uptime exceed the limit below
	b.exec("SHUTDOWN")
	b.db.Close()
	b.db = b.waitForServer(time.Second)
}

func (b *bench) load() {
	start := time.Now()
	b.db.SetMaxOpenConns(1) // the session variable below must apply to later statements
	b.exec("DROP TABLE IF EXISTS " + benchTable + ", tp_bench_seq")
	b.exec("CREATE TABLE tp_bench_seq (n INT PRIMARY KEY)")
	b.exec("SET SESSION cte_max_recursion_depth = 100000")
	const batch = 100000
	b.exec("INSERT INTO tp_bench_seq WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 100000) SELECT n FROM s")
	b.exec("CREATE TABLE " + benchTable + ` (
		id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		customer INT NOT NULL,
		payload VARCHAR(200) NOT NULL)`)
	for done := 0; done < b.rows; done += batch {
		b.exec(fmt.Sprintf(`INSERT INTO %s SELECT id,
			'2020-01-01' + INTERVAL id SECOND,
			'2020-01-01' + INTERVAL (CONV(LEFT(MD5(id), 8), 16, 10) %% %d) SECOND,
			id %% 1000, REPEAT(MD5(id), 6)
			FROM (SELECT n + %d AS id FROM tp_bench_seq WHERE n <= %d) s`,
			benchTable, b.rows, done, b.rows-done))
	}
	b.exec("ALTER TABLE " + benchTable + " ADD INDEX created_at (created_at), ADD INDEX updated_at (updated_at)")
	b.exec("ANALYZE TABLE " + benchTable)

	var version string
	var pool, data, index float64
	b.scan("SELECT VERSION(), @@innodb_buffer_pool_size / 1048576", &version, &pool)
	b.scan("SELECT data_length / 1048576, index_length / 1048576 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = '"+benchTable+"'", &data, &index)
	b.info = fmt.Sprintf("MySQL %s, %d rows, %.0f MB of rows and %.0f MB of secondary indexes, %.0f MB buffer pool, %d CPUs, chunk size %d.",
		version, b.rows, data, index, pool, runtime.NumCPU(), benchChunk)
	b.Logf("loaded in %s: %s", time.Since(start).Round(time.Second), b.info)
}

// outOfTime says when to stop, before go test ends the benchmark in the middle
// of a run. There has to be room for two runs with their setup and restore.
func (b *bench) outOfTime() bool {
	end, ok := b.Deadline()
	if !ok || time.Until(end) >= 15*time.Minute {
		return false
	}
	b.Log("no time left for more runs")
	return true
}

func (b *bench) run(kind string, sc benchScenario, st benchStrategy, rep int) {
	for _, r := range b.results {
		if r.Kind == kind && r.Scenario == sc.Name && r.Strategy == st.Name && r.TimedOut {
			return // it would only time out again
		}
	}

	where := fmt.Sprintf("%s < '2020-01-01' + INTERVAL %d SECOND", sc.Column, b.rows/1000*sc.PerMille)
	want, ok := b.want[sc.Name]
	if !ok {
		b.scan("SELECT COUNT(*), SUM(id) FROM "+benchTable+" WHERE "+where, &want.count, &want.idSum)
		b.want[sc.Name] = want
	}
	if kind == "purge" {
		b.exec("DROP TABLE IF EXISTS tp_bench_saved")
		b.exec("CREATE TABLE tp_bench_saved AS SELECT * FROM " + benchTable + " WHERE " + where)
	}
	visibility := "INVISIBLE"
	if st.Index {
		visibility = "VISIBLE"
	}
	b.exec(fmt.Sprintf("ALTER TABLE %s ALTER INDEX created_at %s, ALTER INDEX updated_at %s", benchTable, visibility, visibility))
	b.restart()

	ctx, cancel := context.WithTimeout(context.Background(), benchLimit)
	defer cancel()
	cfg := Config{DSN: b.dsn, Table: benchTable, Key: "id", Where: where, ScanWindow: st.Window, Deletes: kind == "purge"}
	if st.OrderBy {
		cfg.OrderBy = sc.Column
	}
	s, err := Open(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()

	res := benchResult{Kind: kind, Scenario: sc.Name, Strategy: st.Name, Rep: rep, Expected: want.count}
	rowsBefore, bytesBefore, sortedBefore := b.status("Innodb_rows_read"), b.status("Innodb_data_read"), b.status("Sort_rows")
	var middle any
	if kind == "read" {
		middle, err = b.read(ctx, s, &res, want.idSum)
	} else {
		err = b.purge(ctx, s, &res)
	}
	if err != nil && ctx.Err() != nil {
		res.TimedOut = true
		b.killQueries()
	}
	res.RowsRead = b.status("Innodb_rows_read") - rowsBefore
	res.MBRead = float64(b.status("Innodb_data_read")-bytesBefore) / (1 << 20)
	res.Sorted = b.status("Sort_rows") - sortedBefore
	if !res.TimedOut {
		if err != nil {
			b.Fatalf("%s: %s: %v", sc.Name, st.Name, err)
		}
		if res.Rows != res.Expected {
			b.Fatalf("%s: %s: got %d rows, want %d", sc.Name, st.Name, res.Rows, res.Expected)
		}
	}

	if kind == "read" {
		res.Plan = b.explain(s, middle)
	} else {
		b.exec("INSERT IGNORE INTO " + benchTable + " SELECT * FROM tp_bench_saved")
		var total int
		b.scan("SELECT COUNT(*) FROM "+benchTable, &total)
		if total != b.rows {
			b.Fatalf("table has %d rows after restoring, want %d", total, b.rows)
		}
	}
	line, _ := json.Marshal(res)
	b.Logf("%s", line)
	b.results = append(b.results, res)
	b.report()
}

// read drains the source and checks that it returned exactly the right rows.
// It returns the cursor from halfway, or the last one if it did not get there.
func (b *bench) read(ctx context.Context, s *Source, res *benchResult, idSum uint64) (middle any, err error) {
	seen := make([]bool, b.rows+1)
	var sum uint64
	var cursor any
	for {
		start := time.Now()
		chunk, err := s.ReadChunk(ctx, cursor, benchChunk)
		took := time.Since(start).Seconds()
		res.Seconds += took
		res.Slowest = max(res.Slowest, took)
		if err != nil {
			return middle, err
		}
		if chunk == nil {
			if sum != idSum {
				return middle, errors.New("the source returned the wrong rows")
			}
			return middle, nil
		}
		for _, k := range chunk.Keys {
			id := k.(uint64)
			if seen[id] {
				return middle, fmt.Errorf("row %d was returned twice", id)
			}
			seen[id] = true
			sum += id
		}
		if res.Rows < res.Expected/2 {
			middle = chunk.Cursor
		}
		res.Rows += int64(chunk.Len())
		cursor = chunk.Cursor
	}
}

func (b *bench) purge(ctx context.Context, s *Source, res *benchResult) error {
	r := core.Runner{Source: s, Options: core.Options{
		Job: "bench", Mode: core.ModePurge, ChunkSize: benchChunk, Logger: slog.New(slog.DiscardHandler)}}
	start := time.Now()
	st, err := r.Run(ctx)
	res.Seconds = time.Since(start).Seconds()
	res.Rows = st.Deleted
	return err
}

// explain describes the plan for a read from the cursor.
func (b *bench) explain(s *Source, cursor any) string {
	ctx := context.Background()
	var window any
	var err error
	if s.cfg.ScanWindow > 0 {
		if window, err = s.seek(ctx, cursor, nil, s.cfg.ScanWindow); err != nil {
			b.Fatal(err)
		}
	}
	q, args, err := s.selectQuery(cursor, window, benchChunk)
	if err != nil {
		b.Fatal(err)
	}
	plan, err := s.query(ctx, "EXPLAIN "+q, args)
	if err != nil {
		b.Fatal(err)
	}
	var parts []string
	for i, col := range plan.Columns {
		switch col.Name {
		case "type", "key", "rows", "Extra":
			parts = append(parts, fmt.Sprintf("%s=%v", col.Name, plan.Rows[0][i]))
		}
	}
	return strings.Join(parts, " ")
}

// killQueries stops statements that outlived their client's deadline.
func (b *bench) killQueries() {
	rows, err := b.db.Query("SELECT id FROM performance_schema.processlist WHERE command IN ('Query', 'Execute') AND id <> CONNECTION_ID()")
	if err != nil {
		b.Fatal(err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			b.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		b.db.Exec(fmt.Sprintf("KILL %d", id)) // it may have finished already
	}
}

// report rewrites the result files after every run, so that a cancelled job
// still leaves what it measured.
func (b *bench) report() {
	dir := os.Getenv("TP_BENCH_OUT")
	if dir == "" {
		return
	}
	var md strings.Builder
	fmt.Fprintf(&md, "%s\n\nTotals are medians, with the fastest and slowest run in brackets. Slowest read covers all runs, and read from disk is their mean. The other columns are from the median run (the slower one of the middle two). Every run starts with a cold buffer pool and is stopped after %.0f s.\n",
		b.info, benchLimit.Seconds())
	for _, kind := range []string{"read", "purge"} {
		if kind == "purge" {
			md.WriteString("\nBoth date indexes exist and are maintained in every purge run, even when hidden from the optimizer. A table without them would delete faster.\n")
		}
		for _, sc := range benchScenarios {
			var table strings.Builder
			for _, st := range benchStrategies {
				var runs []benchResult
				for _, r := range b.results {
					if r.Kind == kind && r.Scenario == sc.Name && r.Strategy == st.Name {
						runs = append(runs, r)
					}
				}
				if len(runs) > 0 {
					fmt.Fprintf(&table, "| %s | %s |\n", st.Name, summarize(runs))
				}
			}
			if table.Len() > 0 {
				fmt.Fprintf(&md, "\n### %s: %s\n\n| Strategy | Total | Runs | Slowest read | Rows read by InnoDB | Read from disk | Rows sorted |\n|---|---|---|---|---|---|---|\n%s",
					kind, sc.Name, table.String())
			}
		}
	}
	raw, err := json.MarshalIndent(b.results, "", "  ")
	if err != nil {
		b.Fatal(err)
	}
	for name, data := range map[string][]byte{"report.md": []byte(md.String()), "results.json": raw} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			b.Fatal(err)
		}
	}
}

// summarize formats the runs of one strategy as table cells.
func summarize(runs []benchResult) string {
	slices.SortFunc(runs, func(x, y benchResult) int { return cmp.Compare(x.Seconds, y.Seconds) })
	mid := runs[len(runs)/2]
	slowest := "not measured"
	if mid.Kind == "read" {
		longest := slices.MaxFunc(runs, func(x, y benchResult) int { return cmp.Compare(x.Slowest, y.Slowest) })
		slowest = fmt.Sprintf("%.2f s", longest.Slowest)
	}
	return fmt.Sprintf("%s | %d | %s | %d | %.0f MB | %d", totalCell(runs), len(runs), slowest, mid.RowsRead, meanMBRead(runs), mid.Sorted)
}

// totalCell formats the total times of runs, which must be sorted by time.
func totalCell(runs []benchResult) string {
	first, mid, last := runs[0], runs[len(runs)/2], runs[len(runs)-1]
	if mid.TimedOut {
		return fmt.Sprintf("stopped at %.0f s with %.0f%% done", mid.Seconds, 100*float64(mid.Rows)/float64(mid.Expected))
	}
	over := ""
	if last.TimedOut {
		over = "over "
	}
	return fmt.Sprintf("%.1f s (%.1f to %s%.1f)", medianSeconds(runs), first.Seconds, over, last.Seconds)
}

// medianSeconds expects runs that are sorted by time.
func medianSeconds(runs []benchResult) float64 {
	mid := runs[len(runs)/2]
	if len(runs)%2 == 0 && !mid.TimedOut {
		return (runs[len(runs)/2-1].Seconds + mid.Seconds) / 2
	}
	return mid.Seconds
}

// meanMBRead covers all runs, because a single one shows only one of the two
// layouts that runOrder describes.
func meanMBRead(runs []benchResult) float64 {
	sum := 0.0
	for _, r := range runs {
		sum += r.MBRead
	}
	return sum / float64(len(runs))
}

func TestSummarize(t *testing.T) {
	run := func(secs float64, timedOut bool) benchResult {
		return benchResult{Kind: "read", Seconds: secs, Rows: 50, Expected: 100, MBRead: 100 * secs, TimedOut: timedOut}
	}
	for _, tc := range []struct {
		runs []benchResult
		want string
	}{
		{[]benchResult{run(3, false), run(1, false), run(2, false)}, "2.0 s (1.0 to 3.0) | 3 |"},
		{[]benchResult{run(4, false), run(2, false)}, "3.0 s (2.0 to 4.0) | 2 | 0.00 s | 0 | 300 MB |"},
		{[]benchResult{run(9, false), run(2, false), run(1, false), run(4, false)}, "3.0 s (1.0 to 9.0) | 4 | 0.00 s | 0 | 400 MB |"},
		{[]benchResult{run(300, true), run(280, false), run(270, false)}, "280.0 s (270.0 to over 300.0) | 3 |"},
		{[]benchResult{run(300, true), run(280, false)}, "stopped at 300 s with 50% done | 2 |"},
	} {
		if got := summarize(tc.runs); !strings.HasPrefix(got, tc.want) {
			t.Errorf("got  %s\nwant %s", got, tc.want)
		}
	}

	compared := []compareResult{{benchResult: run(4, false)}, {benchResult: run(1, false)}}
	if got, want := summarizeComparison(compared), "2.5 s (1.0 to 4.0) | 2 | 20 | 0 | 0 | 250 MB |"; !strings.HasPrefix(got, want) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	compared[0].Error = "failed"
	if got, want := summarizeComparison(compared), "1 of 2 runs failed | 2 | - | 0 | 0 | 250 MB |"; !strings.HasPrefix(got, want) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

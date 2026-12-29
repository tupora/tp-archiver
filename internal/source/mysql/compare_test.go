package mysql

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/tupora/tp-archiver/internal/config"
	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
)

// A compareStrategy is one way of running one of the two tools.
type compareStrategy struct {
	Name string
	// PT holds pt-archiver options. It is nil for tp-archiver.
	PT []string
	// ByDate walks the index on the date column instead of the primary key.
	ByDate bool
	Format string // tp-archiver, archive only
	// Workers is tp-archiver's setting. pt-archiver has no such option, so
	// for it this is a number of processes, each with its own date range.
	Workers int
	Readers int // tp-archiver only; zero leaves the setting out
	// Jobs splits tp-archiver's work like pt-archiver's: that many commands run
	// at once, each with its own date range. Zero means one.
	Jobs int
	Tool string // diagnostic: another build of tp-archiver
}

// The manual says that --bulk-delete implies --commit-each. Without the
// latter, 3.7.2 still commits after every row, so it is always given here.
var (
	ptRows     = []string{"--limit", "1000", "--commit-each"}
	ptBulk     = append(slices.Clone(ptRows), "--bulk-delete")
	ptBulkKeys = append(slices.Clone(ptBulk), "--primary-key-only")
	ptRowsFile = append(slices.Clone(ptRows), "--buffer")
	ptBulkFile = append(slices.Clone(ptBulk), "--buffer")
)

var compareStrategies = map[string][]compareStrategy{
	"purge": {
		{Name: "date index, 1 worker, old", ByDate: true, Workers: 1, Tool: "tp-archiver-old"},
		{Name: "date index, 1 worker, d336f29", ByDate: true, Workers: 1, Tool: "tp-archiver-head"},
		{Name: "date index, 1 worker, new", ByDate: true, Workers: 1},
		{Name: "date index, 4 workers, d336f29", ByDate: true, Workers: 4, Tool: "tp-archiver-head"},
		{Name: "date index, 4 workers, new", ByDate: true, Workers: 4},
		{Name: "default options, d336f29", Workers: 1, Tool: "tp-archiver-head"},
		{Name: "default options, new", Workers: 1},
		{Name: "default options, 4 workers, d336f29", Workers: 4, Tool: "tp-archiver-head"},
		{Name: "default options, 4 workers, new", Workers: 4},
	},
}

var _ = map[string][]compareStrategy{
	"purge": {
		{Name: "pt-archiver, default options", PT: []string{}, Workers: 1},
		{Name: "pt-archiver, 1000 rows per commit", PT: ptRows, Workers: 1},
		{Name: "pt-archiver, bulk delete", PT: ptBulk, Workers: 1},
		{Name: "pt-archiver, bulk delete, keys only", PT: ptBulkKeys, Workers: 1},
		{Name: "pt-archiver, bulk delete, date index", PT: ptBulk, ByDate: true, Workers: 1},
		{Name: "pt-archiver, bulk delete, date index, 4 processes", PT: ptBulk, ByDate: true, Workers: 4},
		{Name: "tp-archiver, default options", Workers: 1},
		{Name: "tp-archiver, 4 workers", Workers: 4},
		{Name: "tp-archiver, date index", ByDate: true, Workers: 1},
		{Name: "tp-archiver, date index, 4 workers", ByDate: true, Workers: 4},
		{Name: "tp-archiver, 4 workers, 4 readers", Workers: 4, Readers: 4},
		{Name: "tp-archiver, date index, 4 workers, 4 readers", ByDate: true, Workers: 4, Readers: 4},
		{Name: "tp-archiver, 4 split jobs", Workers: 1, Jobs: 4},
		{Name: "tp-archiver, date index, 4 split jobs", ByDate: true, Workers: 1, Jobs: 4},
	},
	"archive": {
		{Name: "pt-archiver, default options", PT: []string{}, Workers: 1},
		{Name: "pt-archiver, 1000 rows per commit", PT: ptRowsFile, Workers: 1},
		{Name: "pt-archiver, bulk delete", PT: ptBulkFile, Workers: 1},
		{Name: "pt-archiver, bulk delete, date index", PT: ptBulkFile, ByDate: true, Workers: 1},
		{Name: "pt-archiver, bulk delete, date index, 4 processes", PT: ptBulkFile, ByDate: true, Workers: 4},
		{Name: "tp-archiver, default options (Parquet)", Format: "parquet", Workers: 1},
		{Name: "tp-archiver, JSON lines", Format: "jsonl", Workers: 1},
		{Name: "tp-archiver, JSON lines, 4 workers", Format: "jsonl", Workers: 4},
		{Name: "tp-archiver, JSON lines, date index", Format: "jsonl", ByDate: true, Workers: 1},
		{Name: "tp-archiver, JSON lines, date index, 4 workers", Format: "jsonl", ByDate: true, Workers: 4},
		{Name: "tp-archiver, JSON lines, 4 workers, 4 readers", Format: "jsonl", Workers: 4, Readers: 4},
		{Name: "tp-archiver, JSON lines, date index, 4 workers, 4 readers", Format: "jsonl", ByDate: true, Workers: 4, Readers: 4},
		{Name: "tp-archiver, JSON lines, 4 split jobs", Format: "jsonl", Workers: 1, Jobs: 4},
		{Name: "tp-archiver, JSON lines, date index, 4 split jobs", Format: "jsonl", ByDate: true, Workers: 1, Jobs: 4},
	},
}

type compareResult struct {
	benchResult
	// Error is set when a command failed before the time limit.
	Error string `json:"error,omitempty"`
	// Statements includes preparing and closing prepared statements.
	Statements int64 `json:"statements"`
	// MemoryMB is the highest resident memory of the tool, not of the server.
	MemoryMB float64 `json:"tool_memory_mb"`
	// ArchivedOnly and Lost compare the archive with the table: rows that were
	// archived but not deleted, and rows that were deleted but not archived.
	ArchivedOnly int64 `json:"archived_not_deleted"`
	Lost         int64 `json:"deleted_not_archived"`
	Duplicates   int64 `json:"archived_twice"`
	Bytes        int64 `json:"archive_bytes"`
}

func selectStrategies(kind string, only *regexp.Regexp) []compareStrategy {
	return slices.DeleteFunc(slices.Clone(compareStrategies[kind]), func(st compareStrategy) bool {
		return !only.MatchString(st.Name)
	})
}

// TestComparePtArchiver runs the released pt-archiver and tp-archiver on the
// same table and checks what each deleted and archived. Both run as commands
// in the container TP_BENCH_CONTAINER, which must share TP_BENCH_DATA with
// this machine under the same path and reach the server on 127.0.0.1:3306 as
// root without a password. See .github/workflows/benchmark-pt-archiver.yml.
func TestComparePtArchiver(t *testing.T) {
	container := os.Getenv("TP_BENCH_CONTAINER")
	if container == "" {
		t.Skip("TP_BENCH_CONTAINER is not set")
	}
	n, err := strconv.Atoi(os.Getenv("TP_BENCH_ROWS"))
	if err != nil {
		t.Fatalf("TP_BENCH_ROWS: %v", err)
	}
	reps, err := strconv.Atoi(os.Getenv("TP_BENCH_REPS"))
	if err != nil {
		t.Fatalf("TP_BENCH_REPS: %v", err)
	}
	only, err := regexp.Compile(os.Getenv("TP_BENCH_STRATEGIES"))
	if err != nil {
		t.Fatalf("TP_BENCH_STRATEGIES: %v", err)
	}
	c := &comparison{
		bench:     &bench{T: t, dsn: "root@tcp(127.0.0.1:3306)/test", rows: n, want: map[string]benchWant{}},
		container: container,
		data:      os.Getenv("TP_BENCH_DATA"),
		queries:   map[string]string{},
	}
	c.db = c.waitForServer(0)
	c.load()
	c.describe()

	for rep := 1; rep <= reps; rep++ {
		for _, kind := range []string{"purge", "archive"} {
			for _, sc := range benchScenarios {
				if !sc.Purge {
					continue
				}
				// Start each repetition with a different strategy, and go through
				// them backwards every other time, so that neither drift on the
				// machine nor the setup before it favours one of them.
				// Diagnostic: the table alternates between two layouts from run to
				// run. With an odd number of strategies and the same order backwards
				// every other time, each one gets both layouts equally often.
				strategies := selectStrategies(kind, only)
				if n := len(strategies); n > 0 {
					if n%2 == 0 {
						c.Fatal("use an odd number of strategies")
					}
					first := (rep - 1) / 2 * 2 % n
					strategies = append(strategies[first:], strategies[:first]...)
				}
				if rep%2 == 0 {
					slices.Reverse(strategies)
				}
				for _, st := range strategies {
					c.run(kind, sc, st, rep)
				}
			}
		}
	}
}

type comparison struct {
	*bench
	container string
	data      string
	queries   map[string]string // pt-archiver's statements, by strategy
	results   []compareResult
}

// tool runs a command in the container. The time limit is applied inside,
// because stopping docker exec would leave the command running.
func (c *comparison) tool(args ...string) (string, error) {
	all := append([]string{"exec", "-e", "HOME=/tmp", "-e", "TP_BENCH_DSN=" + c.dsn, c.container,
		"timeout", "-s", "KILL", strconv.Itoa(int(benchLimit.Seconds()))}, args...)
	out, err := exec.Command("docker", all...).CombinedOutput()
	return string(out), err
}

// watchMemory follows how much memory the tools use at most, until the function
// it returns is called. That returns the sum over all processes, in MB. It
// needs Linux, where the processes of a container are visible from outside.
func watchMemory() func() float64 {
	stop, done := make(chan struct{}), make(chan float64)
	go func() {
		peaks := map[string]float64{} // by process
		for {
			dirs, _ := filepath.Glob("/proc/[0-9]*")
			for _, dir := range dirs {
				// A process may end at any time, so errors are not a problem.
				if status, err := os.ReadFile(filepath.Join(dir, "status")); err == nil {
					if name, mb := peakMemory(string(status)); strings.HasPrefix(name, "tp-archiver") || name == "pt-archiver" {
						peaks[dir] = max(peaks[dir], mb) // one that is exiting reports none
					}
				}
			}
			select {
			case <-stop:
				total := 0.0
				for _, mb := range peaks {
					total += mb
				}
				done <- total
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	return func() float64 { close(stop); return <-done }
}

// peakMemory reads a process's name and its highest resident memory so far from
// /proc/PID/status.
func peakMemory(status string) (name string, mb float64) {
	for line := range strings.Lines(status) {
		switch f := strings.Fields(line); {
		case len(f) == 2 && f[0] == "Name:":
			name = f[1]
		case len(f) == 3 && f[0] == "VmHWM:":
			kb, _ := strconv.ParseFloat(f[1], 64)
			mb = kb / 1024
		}
	}
	return name, mb
}

func (c *comparison) describe() {
	c.Helper()
	version, err := c.tool("pt-archiver", "--version")
	if err != nil {
		c.Fatalf("pt-archiver --version: %v\n%s", err, version)
	}
	if out, err := c.tool("tp-archiver", "version"); err != nil {
		c.Fatalf("tp-archiver version: %v\n%s", err, out)
	}
	start := time.Now()
	for range 10 {
		c.tool("true")
	}
	c.info += fmt.Sprintf("\n\n%s. Starting a command in the container takes %.2f s, which is included for both tools.",
		strings.TrimSpace(version), time.Since(start).Seconds()/10)
	c.Log(c.info)
}

// commands returns the command lines for a strategy, to be run at once.
func (c *comparison) commands(kind string, sc benchScenario, st compareStrategy, dir string) [][]string {
	var all [][]string
	if st.PT == nil {
		for i := range max(1, st.Jobs) {
			all = append(all, []string{cmp.Or(st.Tool, "tp-archiver"), "run", "-config", configPath(dir, i)})
		}
		return all
	}
	dsn := "h=127.0.0.1,P=3306,u=root,D=test,t=" + benchTable
	if st.ByDate {
		dsn += ",i=" + sc.Column
	}
	for i, where := range dateRanges(sc.Column, c.rows/1000*sc.PerMille, st.Workers) {
		args := []string{"pt-archiver", "--source", dsn, "--where", where,
			// MySQL 8 remembers the auto-increment counter, so the row with the
			// highest key needs no protection. tp-archiver does the same.
			"--no-safe-auto-increment",
			"--no-version-check", "--no-check-charset", "--charset", "utf8mb4"}
		if kind == "purge" {
			args = append(args, "--purge")
		} else {
			args = append(args, "--file", filepath.Join(dir, fmt.Sprintf("rows-%d.tsv", i)))
		}
		all = append(all, append(args, st.PT...))
	}
	return all
}

func configPath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("config-%d.yaml", i))
}

// dateRanges splits the first seconds of the test dates into n conditions that
// do not overlap.
func dateRanges(column string, seconds, n int) []string {
	all := make([]string, n)
	for i := range all {
		all[i] = dateBefore(column, seconds*(i+1)/n)
		if i > 0 {
			all[i] = fmt.Sprintf("%s >= '2020-01-01' + INTERVAL %d SECOND AND %s", column, seconds*i/n, all[i])
		}
	}
	return all
}

func dateBefore(column string, seconds int) string {
	return fmt.Sprintf("%s < '2020-01-01' + INTERVAL %d SECOND", column, seconds)
}

// tools runs commands at the same time and waits for all of them.
func (c *comparison) tools(all [][]string) (string, error) {
	outs, errs := make([]string, len(all)), make([]error, len(all))
	var wg sync.WaitGroup
	for i, args := range all {
		wg.Go(func() { outs[i], errs[i] = c.tool(args...) })
	}
	wg.Wait()
	return strings.Join(outs, "\n"), errors.Join(errs...)
}

// topStatements lists what the server has run most often since it started,
// including a few statements of this test.
func (c *comparison) topStatements() string {
	c.Helper()
	rows, err := c.db.Query("SELECT COUNT_STAR, LEFT(DIGEST_TEXT, 150) FROM performance_schema.events_statements_summary_by_digest WHERE DIGEST_TEXT IS NOT NULL ORDER BY COUNT_STAR DESC LIMIT 6")
	if err != nil {
		c.Fatal(err)
	}
	defer rows.Close()
	var out strings.Builder
	for rows.Next() {
		var n int64
		var text string
		if err := rows.Scan(&n, &text); err != nil {
			c.Fatal(err)
		}
		fmt.Fprintf(&out, "%8d x %s\n", n, text)
	}
	return out.String()
}

// config is the job file of tp-archiver's command i. Settings that are left out
// have their default value, including chunk_size, which is benchChunk. The
// checkpoint and the archive are stored under the job's name.
func (c *comparison) config(kind string, sc benchScenario, st compareStrategy, i int, where, dir string) string {
	s := fmt.Sprintf(`jobs:
  - name: bench-%d
    mode: %s
    workers: %d
    source:
      driver: mysql
      dsn_env: TP_BENCH_DSN
      table: %s
      key: id
      where: %q
`, i, kind, st.Workers, benchTable, where)
	if st.ByDate {
		s += "      order_by: " + sc.Column + "\n"
	}
	if kind == "archive" {
		s += fmt.Sprintf("    format: %s\n    sink:\n      driver: local\n      path: %q\n", st.Format, dir)
	}
	if st.Readers > 0 {
		s += fmt.Sprintf("    readers: %d\n", st.Readers)
	}
	return s
}

func (c *comparison) run(kind string, sc benchScenario, st compareStrategy, rep int) {
	for _, r := range c.results {
		if r.Kind == kind && r.Scenario == sc.Name && r.Strategy == st.Name && r.TimedOut {
			return // it would only time out again
		}
	}
	if end, ok := c.Deadline(); ok && time.Until(end) < 15*time.Minute {
		c.Logf("no time left for %s: %s: %s, repetition %d", kind, sc.Name, st.Name, rep)
		return
	}
	label := kind + ": " + sc.Name + ": " + st.Name

	where := dateBefore(sc.Column, c.rows/1000*sc.PerMille)
	c.exec("DROP TABLE IF EXISTS tp_bench_saved")
	c.exec("CREATE TABLE tp_bench_saved AS SELECT * FROM " + benchTable + " WHERE " + where)
	var expected int64
	c.scan("SELECT COUNT(*) FROM tp_bench_saved", &expected)

	dir, err := os.MkdirTemp(c.data, "run-")
	if err != nil {
		c.Fatal(err)
	}
	defer os.RemoveAll(dir)
	all := c.commands(kind, sc, st, dir)
	_, described := c.queries[label]
	if st.PT == nil {
		for i, where := range dateRanges(sc.Column, c.rows/1000*sc.PerMille, len(all)) {
			if err := os.WriteFile(configPath(dir, i), []byte(c.config(kind, sc, st, i, where, dir)), 0o644); err != nil {
				c.Fatal(err)
			}
		}
	} else if !described {
		out, err := c.tool(append(slices.Clone(all[len(all)-1]), "--dry-run")...)
		if err != nil {
			c.Fatalf("%s: dry run: %v\n%s", label, err, out)
		}
		c.queries[label] = strings.Join(all[len(all)-1], " ") + "\n" + out
	}
	c.restart()

	res := compareResult{benchResult: benchResult{Kind: kind, Scenario: sc.Name, Strategy: st.Name, Rep: rep, Expected: expected}}
	names := []string{"Innodb_rows_read", "Innodb_data_read", "Sort_rows",
		"Questions", "Com_stmt_prepare", "Com_stmt_close"} // Questions leaves out the other two
	before := make([]int64, len(names))
	for i, name := range names {
		before[i] = c.status(name)
	}
	start := time.Now()
	memory := watchMemory()
	out, err := c.tools(all)
	res.Seconds = time.Since(start).Seconds()
	res.MemoryMB = memory()
	delta := make([]int64, len(names))
	for i, name := range names {
		delta[i] = c.status(name) - before[i]
	}
	res.RowsRead, res.MBRead, res.Sorted, res.Statements = delta[0], float64(delta[1])/(1<<20), delta[2], delta[3]+delta[4]+delta[5]
	if !described {
		c.queries[label] += c.topStatements()
	}
	if err != nil {
		if res.Seconds < benchLimit.Seconds() {
			res.Error = fmt.Sprintf("%v: %s", err, tail(out))
		} else {
			res.TimedOut = true
		}
		c.killQueries()
		time.Sleep(2 * time.Second) // lets the server roll back
	}
	var encrypted int64
	c.scan("SELECT COUNT(*) FROM performance_schema.global_variables WHERE VARIABLE_NAME = 'tls_version' AND VARIABLE_VALUE <> ''", &encrypted)
	if encrypted > 0 {
		c.Fatal("the server offers TLS, which only one of the tools would use")
	}

	c.verify(kind, dir, &res)
	if res.Rows == 0 {
		c.Logf("%s deleted nothing: %s", label, tail(out))
	}

	c.exec("INSERT IGNORE INTO " + benchTable + " SELECT * FROM tp_bench_saved")
	var total int
	c.scan("SELECT COUNT(*) FROM "+benchTable, &total)
	if total != c.rows {
		c.Fatalf("table has %d rows after restoring, want %d", total, c.rows)
	}
	line, _ := json.Marshal(res)
	c.Logf("%s", line)
	c.results = append(c.results, res)
	c.report()
}

// verify compares the table and the archive with the rows that should have
// been moved. It stops the test if a row was deleted that did not match.
func (c *comparison) verify(kind, dir string, res *compareResult) {
	c.Helper()
	deleted := make([]bool, c.rows+1)
	rows, err := c.db.Query("SELECT s.id FROM tp_bench_saved s LEFT JOIN " + benchTable + " t ON t.id = s.id WHERE t.id IS NULL")
	if err != nil {
		c.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			c.Fatal(err)
		}
		deleted[id] = true
		res.Rows++
	}
	if err := rows.Err(); err != nil {
		c.Fatal(err)
	}
	var left int64
	c.scan("SELECT COUNT(*) FROM "+benchTable, &left)
	if int64(c.rows)-left != res.Rows {
		c.Fatalf("%s: %s: %s: deleted rows that did not match", kind, res.Scenario, res.Strategy)
	}
	if kind == "purge" {
		return
	}

	archived := make([]bool, c.rows+1)
	res.Bytes, err = readArchive(dir, func(id int) error {
		if id < 1 || id > c.rows {
			return fmt.Errorf("unknown row %d", id)
		}
		if archived[id] {
			res.Duplicates++
		}
		archived[id] = true
		return nil
	})
	if err != nil {
		c.Fatalf("%s: %s: %v", res.Scenario, res.Strategy, err)
	}
	for id := range archived {
		switch {
		case archived[id] && !deleted[id]:
			res.ArchivedOnly++
		case deleted[id] && !archived[id]:
			res.Lost++
		}
	}
}

// readArchive calls row for every complete row in the archive files under
// dir, after checking its payload. It returns the size of those files.
func readArchive(dir string, row func(id int) error) (size int64, err error) {
	check := func(id int, payload string) error {
		sum := md5.Sum([]byte(strconv.Itoa(id)))
		if payload != strings.Repeat(hex.EncodeToString(sum[:]), 6) {
			return fmt.Errorf("row %d has the wrong payload", id)
		}
		return row(id)
	}
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		read := map[string]func(*os.File, func(int, string) error) error{
			".tsv": readTSV, ".jsonl": readJSONL, ".parquet": readParquet,
		}[filepath.Ext(path)]
		if read == nil {
			return nil // state, manifests and the job file
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		size += info.Size()
		if err := read(f, check); err != nil {
			return fmt.Errorf("%s: %w", filepath.Base(path), err)
		}
		return nil
	})
	return size, err
}

// readTSV reads pt-archiver's default format. No value in the test table
// needs escaping. A last line without an end is a row cut off by the time limit.
func readTSV(f *os.File, row func(int, string) error) error {
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil
		}
		cols := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		if len(cols) != 5 {
			return fmt.Errorf("line has %d columns", len(cols))
		}
		id, err := strconv.Atoi(cols[0])
		if err != nil {
			return err
		}
		if err := row(id, cols[4]); err != nil {
			return err
		}
	}
}

func readJSONL(f *os.File, row func(int, string) error) error {
	dec := json.NewDecoder(bufio.NewReaderSize(f, 1<<20))
	for dec.More() {
		var v struct {
			ID      int    `json:"id"`
			Payload string `json:"payload"`
		}
		if err := dec.Decode(&v); err != nil {
			return err
		}
		if err := row(v.ID, v.Payload); err != nil {
			return err
		}
	}
	return nil
}

func readParquet(f *os.File, row func(int, string) error) error {
	tbl, err := pqarrow.ReadTable(context.Background(), f,
		parquet.NewReaderProperties(memory.DefaultAllocator), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return err
	}
	defer tbl.Release()
	r := array.NewTableReader(tbl, 0)
	defer r.Release()
	for r.Next() {
		ids, ok1 := r.RecordBatch().Column(0).(*array.Uint64)
		payloads, ok2 := r.RecordBatch().Column(4).(*array.String)
		if !ok1 || !ok2 {
			return errors.New("unexpected column types")
		}
		for i := range ids.Len() {
			if err := row(int(ids.Value(i)), payloads.Value(i)); err != nil {
				return err
			}
		}
	}
	return r.Err()
}

func tail(s string) string {
	return s[max(0, len(s)-2000):]
}

func (c *comparison) report() {
	dir := os.Getenv("TP_BENCH_OUT")
	if dir == "" {
		return
	}
	var md, queries strings.Builder
	fmt.Fprintf(&md, "%s\n\nTotals are medians of whole commands, with the fastest and slowest run in brackets. The other columns are from the median run (the slower one of two), except the last three, which are the worst of all runs. Every run starts with a cold buffer pool and is stopped after %.0f s.\n\n"+
		"With one worker, tp-archiver still reads the next chunk while it processes the current one, and so does each of the split jobs, which are separate commands with one worker and one date range each. When archiving, it syncs every chunk to disk and reads it back before deleting. pt-archiver documents only that it flushes its file.\n",
		c.info, benchLimit.Seconds())
	for _, kind := range []string{"purge", "archive"} {
		for _, sc := range benchScenarios {
			var table strings.Builder
			for _, st := range compareStrategies[kind] {
				var runs []compareResult
				for _, r := range c.results {
					if r.Kind == kind && r.Scenario == sc.Name && r.Strategy == st.Name {
						runs = append(runs, r)
					}
				}
				if len(runs) > 0 {
					fmt.Fprintf(&table, "| %s | %s |\n", st.Name, summarizeComparison(runs))
				}
				if q, ok := c.queries[kind+": "+sc.Name+": "+st.Name]; ok {
					fmt.Fprintf(&queries, "## %s: %s: %s\n%s\n", kind, sc.Name, st.Name, q)
				}
			}
			if table.Len() > 0 {
				fmt.Fprintf(&md, "\n### %s: %s\n\n| Strategy | Total | Runs | Rows per second | Statements | Rows read by InnoDB | Read from disk | Memory of the tool | Archive size | Rows not deleted | Archived twice | Deleted, not archived |\n|---|---|---|---|---|---|---|---|---|---|---|---|\n%s",
					kind, sc.Name, table.String())
			}
		}
	}
	raw, err := json.MarshalIndent(c.results, "", "  ")
	if err != nil {
		c.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"report.md": []byte(md.String()), "results.json": raw, "pt-archiver-queries.txt": []byte(queries.String()),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			c.Fatal(err)
		}
	}
}

// summarizeComparison formats the runs of one strategy as table cells.
func summarizeComparison(runs []compareResult) string {
	slices.SortFunc(runs, func(x, y compareResult) int { return cmp.Compare(x.Seconds, y.Seconds) })
	plain := make([]benchResult, len(runs))
	var left, twice, lost int64
	failed := 0
	for i, r := range runs {
		plain[i] = r.benchResult
		left = max(left, r.Expected-r.Rows)
		twice = max(twice, r.Duplicates)
		lost = max(lost, r.Lost)
		if r.Error != "" {
			failed++
		}
	}
	mid := runs[len(runs)/2]
	total, size, archive := totalCell(plain), "-", "- | -"
	if failed > 0 {
		total = fmt.Sprintf("%d of %d runs failed", failed, len(runs))
	}
	if mid.Kind == "archive" {
		size, archive = fmt.Sprintf("%.0f MB", float64(mid.Bytes)/(1<<20)), fmt.Sprintf("%d | %d", twice, lost)
	}
	return fmt.Sprintf("%s | %d | %.0f | %d | %d | %.0f MB | %.0f MB | %s | %d | %s", total, len(runs),
		float64(mid.Rows)/mid.Seconds, mid.Statements, mid.RowsRead, mid.MBRead, mid.MemoryMB, size, left, archive)
}

// TestSplitJobs checks that split jobs select what the pt-archiver processes
// do, and that they cannot overwrite each other's files.
func TestSplitJobs(t *testing.T) {
	c := &comparison{bench: &bench{rows: 5000000}}
	sc, dir := benchScenarios[2], t.TempDir()
	pt := c.commands("archive", sc, compareStrategy{PT: ptBulkFile, ByDate: true, Workers: 4}, dir)
	st := compareStrategy{Format: "jsonl", ByDate: true, Workers: 1, Jobs: 4}
	tp := c.commands("archive", sc, st, dir)
	ranges := dateRanges(sc.Column, 50000, 4)
	if len(pt) != 4 || len(tp) != 4 || len(ranges) != 4 {
		t.Fatalf("got %d, %d and %d parts, want 4", len(pt), len(tp), len(ranges))
	}
	names, files := map[string]bool{}, map[string]bool{}
	for i, where := range ranges {
		if !slices.Contains(pt[i], where) {
			t.Errorf("pt-archiver process %d does not select %q", i, where)
		}
		cfg, err := config.Parse([]byte(c.config("archive", sc, st, i, where, dir)))
		if err != nil {
			t.Fatal(err)
		}
		if got := cfg.Jobs[0].Source.Where; got != where {
			t.Errorf("job %d selects %q, want %q", i, got, where)
		}
		names[cfg.Jobs[0].Name] = true
		files[tp[i][len(tp[i])-1]] = true
	}
	if len(names) != 4 || len(files) != 4 {
		t.Errorf("jobs share a name or a config file: %v, %v", names, files)
	}
}

func TestReadArchive(t *testing.T) {
	dir := t.TempDir()
	payload := func(id int) string {
		sum := md5.Sum([]byte(strconv.Itoa(id)))
		return strings.Repeat(hex.EncodeToString(sum[:]), 6)
	}
	chunk := func(id int) *core.Chunk {
		return &core.Chunk{
			Columns: []core.Column{{Name: "id", Kind: core.KindUint}, {Name: "created_at", Kind: core.KindString},
				{Name: "updated_at", Kind: core.KindString}, {Name: "customer", Kind: core.KindInt}, {Name: "payload", Kind: core.KindString}},
			Rows: [][]any{{uint64(id), "a", "b", int64(1), payload(id)}},
			Keys: []any{uint64(id)},
		}
	}
	js, err := format.JSONL{}.Encode(chunk(2))
	if err != nil {
		t.Fatal(err)
	}
	pq, err := format.Parquet{}.Encode(chunk(3))
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, data []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tsv := "1\ta\tb\t1\t" + payload(1) + "\n"
	write("rows.tsv", []byte(tsv+"4\ta\tb"))
	write("chunk.jsonl", js)
	write("chunk.parquet", pq)
	write("chunk.manifest.json", []byte("{}"))

	var got []int
	size, err := readArchive(dir, func(id int) error { got = append(got, id); return nil })
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := len(tsv) + 5 + len(js) + len(pq); !slices.Equal(got, []int{1, 2, 3}) || size != int64(want) {
		t.Fatalf("got rows %v and %d bytes, want %d", got, size, want)
	}

	write("bad.jsonl", bytes.Replace(js, []byte(payload(2)), []byte("x"), 1))
	if _, err := readArchive(dir, func(int) error { return nil }); err == nil {
		t.Fatal("a damaged row was accepted")
	}
}

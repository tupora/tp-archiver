package mysql

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
)

// A variant purges the same spread-out rows through the date index, with one
// thing changed at a time.
type variant struct {
	Name string
	PT   bool // run pt-archiver instead
	// Serial waits for a chunk to be deleted before reading the next one.
	Serial bool
	// Range deletes a chunk by its date range instead of by its keys.
	Range bool
	// NoView reads without a consistent snapshot, so that reading never holds
	// back the server's removal of deleted rows.
	NoView bool
	// Real runs the tp-archiver command instead of its code inside this test.
	Real bool
	// PoolMB is the size of the buffer pool. The server accepts multiples of 128.
	PoolMB int
}

// The first experiment, which tried the other settings, is in the history of
// this file.
var variants = func() []variant {
	var all []variant
	for mb := 128; mb <= 1024; mb += 128 {
		all = append(all,
			variant{Name: "overlap", PoolMB: mb},
			variant{Name: "serial", PoolMB: mb, Serial: true},
			variant{Name: "command", PoolMB: mb, Real: true})
	}
	return all
}()

type diagnosis struct {
	Variant    string  `json:"variant"`
	PoolMB     int     `json:"pool_mb"`
	PoolPages  int64   `json:"pool_pages"` // as the server reports it
	Rep        int     `json:"rep"`
	Seconds    float64 `json:"seconds"`
	MBRead     float64 `json:"mb_read"`
	MBAfter    float64 `json:"mb_read_after_end"` // by cleanup that was still pending
	ReadAhead  int64   `json:"read_ahead_pages"`
	MaxHistory int64   `json:"max_history_length"`
	EndHistory int64   `json:"history_length_at_end"`
	// IO counts reads and writes of data files by the thread that did them.
	IO         map[string]int64 `json:"data_file_io"`
	ReadSecs   float64          `json:"reading_seconds"`
	DeleteSecs float64          `json:"deleting_seconds"`
}

// diagSource reads and deletes on one connection each, so that the server's
// per-thread counters tell them apart.
type diagSource struct {
	*Source
	del     *Source
	v       variant
	pending sync.WaitGroup
	history func() int64
	res     *diagnosis
}

func (d *diagSource) ReadChunk(ctx context.Context, cursor any, limit int) (*core.Chunk, error) {
	if d.v.Serial {
		d.pending.Wait()
	}
	start := time.Now()
	chunk, err := d.Source.ReadChunk(ctx, cursor, limit)
	d.res.ReadSecs += time.Since(start).Seconds()
	if chunk != nil && chunk.Len() > 0 {
		d.pending.Add(1)
	}
	return chunk, err
}

func (d *diagSource) DeleteChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	defer d.pending.Done()
	start := time.Now()
	defer func() {
		d.res.DeleteSecs += time.Since(start).Seconds()
		d.res.MaxHistory = max(d.res.MaxHistory, d.history())
	}()
	if !d.v.Range {
		return d.del.DeleteChunk(ctx, c)
	}
	res, err := d.del.db.ExecContext(ctx, "DELETE FROM "+benchTable+" WHERE updated_at >= ? AND updated_at <= ? AND ("+d.del.cfg.Where+") LIMIT ?",
		c.Rows[0][2], c.Rows[c.Len()-1][2], c.Len())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func TestDiagnose(t *testing.T) {
	container := os.Getenv("TP_BENCH_CONTAINER")
	if container == "" {
		t.Skip("TP_BENCH_CONTAINER is not set")
	}
	n, err := strconv.Atoi(os.Getenv("TP_BENCH_ROWS"))
	if err != nil {
		t.Fatal(err)
	}
	reps, err := strconv.Atoi(os.Getenv("TP_BENCH_REPS"))
	if err != nil {
		t.Fatal(err)
	}
	c := &comparison{
		bench:     &bench{T: t, dsn: "root@tcp(127.0.0.1:3306)/test", rows: n},
		container: container,
		data:      os.Getenv("TP_BENCH_DATA"),
	}
	c.db = c.waitForServer(0)
	c.load()

	var results []diagnosis
	for rep := 1; rep <= reps; rep++ {
		// A different order each time, the same in every execution.
		for _, i := range rand.New(rand.NewPCG(uint64(rep), 0)).Perm(len(variants)) {
			results = append(results, c.diagnose(variants[i], rep))
			c.writeDiagnosis(results)
		}
	}
}

func (c *comparison) history() int64 {
	var n int64
	c.scan("SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'trx_rseg_history_len'", &n)
	return n
}

// threadIO returns data file operations by thread. Connections are named by
// their id, other threads by what they do.
func (c *comparison) threadIO() map[string]int64 {
	c.Helper()
	rows, err := c.db.Query(`SELECT t.NAME, COALESCE(t.PROCESSLIST_ID, 0), t.TYPE, w.COUNT_STAR
		FROM performance_schema.events_waits_summary_by_thread_by_event_name w
		JOIN performance_schema.threads t ON t.THREAD_ID = w.THREAD_ID
		WHERE w.EVENT_NAME = 'wait/io/file/innodb/innodb_data_file' AND w.COUNT_STAR > 0`)
	if err != nil {
		c.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var name, kind string
		var id, n int64
		if err := rows.Scan(&name, &id, &kind, &n); err != nil {
			c.Fatal(err)
		}
		name = strings.TrimPrefix(name, "thread/")
		if kind == "FOREGROUND" {
			name = fmt.Sprintf("connection %d", id)
		}
		out[name] += n
	}
	if err := rows.Err(); err != nil {
		c.Fatal(err)
	}
	return out
}

func (c *comparison) diagnose(v variant, rep int) diagnosis {
	sc := benchScenario{Name: "spread out, 1% match", Column: "updated_at", PerMille: 10}
	where := dateBefore(sc.Column, c.rows/1000*sc.PerMille)
	c.exec("DROP TABLE IF EXISTS tp_bench_saved")
	c.exec("CREATE TABLE tp_bench_saved AS SELECT * FROM " + benchTable + " WHERE " + where)
	var expected int64
	c.scan("SELECT COUNT(*) FROM tp_bench_saved", &expected)
	c.restart()
	// Status is in pages of 16 KB and shows when resizing has really finished.
	c.exec(fmt.Sprintf("SET GLOBAL innodb_buffer_pool_size = %d", v.PoolMB<<20))
	var pages int64
	for i := 0; math.Abs(float64(pages)/float64(v.PoolMB*64)-1) > 0.02; i++ {
		if i == 60 {
			c.Fatalf("buffer pool has %d pages, want %d MB", pages, v.PoolMB)
		}
		time.Sleep(time.Second)
		pages = c.status("Innodb_buffer_pool_pages_total")
	}

	ctx := context.Background()
	res := diagnosis{Variant: v.Name, PoolMB: v.PoolMB, PoolPages: pages, Rep: rep, IO: map[string]int64{}}
	names := map[string]string{}
	st := compareStrategy{ByDate: true, Workers: 1}
	if v.PT {
		st.PT = ptBulk
	}
	dir, err := os.MkdirTemp(c.data, "run-")
	if err != nil {
		c.Fatal(err)
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(c.config("purge", sc, st, where, dir)), 0o644); err != nil {
		c.Fatal(err)
	}
	var src *diagSource
	if !v.PT && !v.Real {
		cfg := Config{DSN: c.dsn, Table: benchTable, Key: "id", Where: where, OrderBy: sc.Column, Deletes: true}
		del, err := Open(ctx, cfg)
		if err != nil {
			c.Fatal(err)
		}
		defer del.Close()
		if v.NoView {
			cfg.DSN += "?transaction_isolation=%27READ-UNCOMMITTED%27"
		}
		read, err := Open(ctx, cfg)
		if err != nil {
			c.Fatal(err)
		}
		defer read.Close()
		for name, s := range map[string]*Source{"reader": read, "deleter": del} {
			s.db.SetMaxOpenConns(1)
			var id int64
			if err := s.db.QueryRow("SELECT CONNECTION_ID()").Scan(&id); err != nil {
				c.Fatal(err)
			}
			names[fmt.Sprintf("connection %d", id)] = name
		}
		src = &diagSource{Source: read, del: del, v: v, history: c.history, res: &res}
	}

	ioBefore := c.threadIO()
	bytes, ahead := c.status("Innodb_data_read"), c.status("Innodb_buffer_pool_read_ahead")
	start := time.Now()
	if v.PT || v.Real {
		if out, err := c.tools(c.commands("purge", sc, st, dir)); err != nil {
			c.Fatalf("%s: %v\n%s", v.Name, err, tail(out))
		}
	} else {
		r := core.Runner{Source: src, Options: core.Options{
			Job: "diagnose", Mode: core.ModePurge, ChunkSize: benchChunk, Logger: slog.New(slog.DiscardHandler)}}
		if _, err := r.Run(ctx); err != nil {
			c.Fatalf("%s: %v", v.Name, err)
		}
	}
	res.Seconds = time.Since(start).Seconds()
	end := c.status("Innodb_data_read")
	res.MBRead = float64(end-bytes) / (1 << 20)
	res.ReadAhead = c.status("Innodb_buffer_pool_read_ahead") - ahead
	res.EndHistory = c.history()
	for name, n := range c.threadIO() {
		label := cmp.Or(names[name], name)
		if n -= ioBefore[name]; n > 0 {
			res.IO[label] += n
		}
	}

	// Deleted rows are removed in the background. Wait until that stops
	// reading, to see how much of it was put off until after the end.
	last, quiet := end, 0
	for i := 0; i < 240 && quiet < 6; i++ {
		time.Sleep(500 * time.Millisecond)
		now := c.status("Innodb_data_read")
		if now == last {
			quiet++
		} else {
			quiet = 0
		}
		last = now
	}
	res.MBAfter = float64(last-end) / (1 << 20)

	var left, matching int64
	c.scan("SELECT COUNT(*) FROM "+benchTable, &left)
	c.scan("SELECT COUNT(*) FROM "+benchTable+" WHERE "+where, &matching)
	if left != int64(c.rows)-expected || matching != 0 {
		c.Fatalf("%s: %d rows left, %d of them matching", v.Name, left, matching)
	}
	c.exec("INSERT IGNORE INTO " + benchTable + " SELECT * FROM tp_bench_saved")
	line, _ := json.Marshal(res)
	c.Logf("%s", line)
	return res
}

func (c *comparison) writeDiagnosis(results []diagnosis) {
	dir := os.Getenv("TP_BENCH_OUT")
	if dir == "" {
		return
	}
	var md strings.Builder
	fmt.Fprintf(&md, "%s\n\nThe buffer pool size above does not apply. Seconds and MB read list every run in the same order; the other columns are from the median run by data read.\n\n| Pool | Variant | Seconds | MB read | MB read after the end | Data file operations |\n|---|---|---|---|---|---|\n", c.info)
	for _, v := range variants {
		var runs []diagnosis
		for _, r := range results {
			if r.Variant == v.Name && r.PoolMB == v.PoolMB {
				runs = append(runs, r)
			}
		}
		if len(runs) == 0 {
			continue
		}
		slices.SortFunc(runs, func(x, y diagnosis) int { return cmp.Compare(x.MBRead, y.MBRead) })
		var secs, all, io []string
		for _, r := range runs {
			secs = append(secs, fmt.Sprintf("%.1f", r.Seconds))
			all = append(all, fmt.Sprintf("%.0f", r.MBRead))
		}
		mid := runs[len(runs)/2]
		for _, name := range slices.Sorted(maps.Keys(mid.IO)) {
			io = append(io, fmt.Sprintf("%s %d", name, mid.IO[name]))
		}
		fmt.Fprintf(&md, "| %d MB | %s | %s | %s | %.0f | %s |\n", v.PoolMB, v.Name, strings.Join(secs, ", "),
			strings.Join(all, ", "), mid.MBAfter, strings.Join(io, "; "))
	}
	raw, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		c.Fatal(err)
	}
	for name, data := range map[string][]byte{"report.md": []byte(md.String()), "results.json": raw} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			c.Fatal(err)
		}
	}
}

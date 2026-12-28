package mysql

import (
	"context"
	"math"
	"os"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

func TestSelectQuery(t *testing.T) {
	cases := []struct {
		name           string
		src            Source
		cursor, window any
		want           string
		args           []any
	}{
		{
			name: "first read",
			src:  Source{cfg: Config{Table: "or`ders", Key: "id"}},
			want: "SELECT * FROM `or``ders` ORDER BY `id` LIMIT ?",
			args: []any{10},
		},
		{
			name:   "key window",
			src:    Source{cfg: Config{Table: "t", Key: "id", Where: "a = 1 OR b = 2"}, keepFrom: int64(99)},
			cursor: int64(5), window: int64(50),
			want: "SELECT * FROM `t` WHERE (a = 1 OR b = 2) AND `id` < ? AND `id` > ? AND `id` <= ? ORDER BY `id` LIMIT ?",
			args: []any{int64(99), int64(5), int64(50), 10},
		},
		{
			name:   "order by",
			src:    Source{cfg: Config{Table: "t", Key: "id", OrderBy: "at"}},
			cursor: []any{"2024-01-01", int64(5)},
			want:   "SELECT * FROM `t` WHERE `at` >= ? AND (`at` > ? OR `id` > ?) ORDER BY `at`, `id` LIMIT ?",
			args:   []any{"2024-01-01", "2024-01-01", int64(5), 10},
		},
		{
			name:   "order by, part",
			src:    Source{cfg: Config{Table: "t", Key: "id", OrderBy: "at"}},
			window: []any{"2024-01-01", int64(5)},
			want:   "SELECT * FROM `t` WHERE `at` <= ? AND (`at` < ? OR `id` <= ?) ORDER BY `at`, `id` LIMIT ?",
			args:   []any{"2024-01-01", "2024-01-01", int64(5), 10},
		},
		{
			name:   "keys only",
			src:    Source{cfg: Config{Table: "t", Key: "id", KeysOnly: true}},
			cursor: int64(5),
			want:   "SELECT `id` FROM `t` WHERE `id` > ? ORDER BY `id` LIMIT ?",
			args:   []any{int64(5), 10},
		},
		{
			name: "keys only, order by",
			src:  Source{cfg: Config{Table: "t", Key: "id", OrderBy: "at", KeysOnly: true}},
			want: "SELECT `at`, `id` FROM `t` ORDER BY `at`, `id` LIMIT ?",
			args: []any{10},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, args, err := tc.src.selectQuery(tc.cursor, tc.window, 10)
			if err != nil || got != tc.want || !reflect.DeepEqual(args, tc.args) {
				t.Errorf("got  %s %v (%v)\nwant %s %v", got, args, err, tc.want, tc.args)
			}
		})
	}
}

func TestDeleteQuery(t *testing.T) {
	s := &Source{cfg: Config{Table: "t", Key: "id", Where: "a = 1 OR b = 2", OrderBy: "at"}}
	want := "DELETE FROM `t` WHERE `id` IN (?,?,?) AND (a = 1 OR b = 2)"
	if got := s.deleteQuery(3); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestRemembersAutoIncrement(t *testing.T) {
	for version, want := range map[string]bool{
		"5.7.44-log":             false,
		"8.0.36":                 true,
		"8.4.3":                  true,
		"10.1.48-MariaDB":        false,
		"10.11.6-MariaDB-ubu22":  true,
		"5.5.5-10.4.12-MariaDB":  false, // proxy prefix: err on the safe side
		"something unparseable!": false,
	} {
		if got := remembersAutoIncrement(version); got != want {
			t.Errorf("%s: got %v, want %v", version, got, want)
		}
	}
}

func TestConvertRejectsInvalidText(t *testing.T) {
	if _, err := convert([]byte{0xff}, core.KindString); err == nil {
		t.Fatal("expected an error for invalid UTF-8")
	}
}

// The driver reuses its memory for the next row.
func TestCellCopiesBytes(t *testing.T) {
	c := cell{kind: core.KindBytes}
	src := []byte("first")
	if err := c.Scan(src); err != nil {
		t.Fatal(err)
	}
	copy(src, "other")
	if got := string(c.v.([]byte)); got != "first" {
		t.Fatalf("got %q", got)
	}
}

// TestWideRows checks on MySQL that chunks of wide rows stay small, and that
// after the first one they are not cut short any more, which would cost a
// connection each. See TestArchiveIntegration.
func TestWideRows(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	ctx := context.Background()
	db, err := connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"DROP TABLE IF EXISTS tp_test_wide",
		"CREATE TABLE tp_test_wide (id INT PRIMARY KEY, body MEDIUMTEXT)",
		"INSERT INTO tp_test_wide WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 100) SELECT n, REPEAT('x', 100000) FROM s",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	defer db.ExecContext(ctx, "DROP TABLE tp_test_wide")

	s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_wide", Key: "id", ScanWindow: 1000, MaxChunkBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var cursor any
	var sizes []int
	total := 0
	for {
		c, err := s.ReadChunk(ctx, cursor, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if c == nil {
			break
		}
		cursor = c.Cursor
		if c.Len() > 0 {
			sizes = append(sizes, c.Len())
			total += c.Len()
		}
	}
	// The first chunk ends with the row that reaches 1 MB, the others before it.
	if total != 100 || sizes[0] != 11 || slices.Max(sizes[1:]) >= 11 {
		t.Fatalf("read %d rows in chunks of %v", total, sizes)
	}
}

// keyRecorder is an encoder that remembers which rows it was given, and how
// many chunks were at least limit bytes long.
type keyRecorder struct {
	format.JSONL
	limit int
	mu    sync.Mutex
	keys  []int64
	cut   int
}

func (e *keyRecorder) Encode(c *core.Chunk) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	size := 0
	for i, row := range c.Rows {
		e.keys = append(e.keys, c.Keys[i].(int64))
		size += len(row[1].(string))
	}
	if size >= e.limit {
		e.cut++
	}
	return e.JSONL.Encode(c)
}

// TestCutChunksSkipNothing checks on MySQL that the rows after a chunk that was
// cut short are read too: in the same window, in the same part, and by a copy,
// which would never come back for them. See TestArchiveIntegration.
func TestCutChunksSkipNothing(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	for _, tc := range []struct {
		name    string
		mode    core.Mode
		orderBy string
		readers int
	}{
		{"copy", core.ModeCopy, "", 1},
		{"archive", core.ModeArchive, "", 1},
		{"archive, 3 readers", core.ModeArchive, "", 3},
		{"archive, order by, 3 readers", core.ModeArchive, "day", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := db.ExecContext(ctx, q, args...); err != nil {
					t.Fatal(err)
				}
			}
			// The small rows make the reader ask for many again, so that it is
			// cut short at the large ones every time.
			insert := func(from, to int) {
				for n := from; n <= to; n++ {
					size := 10
					if n%20 >= 10 {
						size = 200_000
					}
					exec("INSERT INTO tp_test_cut VALUES (?, REPEAT('x', ?), '2024-01-01' + INTERVAL ? DAY)", n, size, n/7)
				}
			}
			exec("DROP TABLE IF EXISTS tp_test_cut")
			exec("CREATE TABLE tp_test_cut (id INT PRIMARY KEY, body MEDIUMTEXT, day DATE NOT NULL, KEY (day))")
			defer exec("DROP TABLE tp_test_cut")
			insert(1, 200)

			cfg := Config{DSN: dsn, Table: "tp_test_cut", Key: "id", OrderBy: tc.orderBy, ScanWindow: 70,
				MaxChunkBytes: 500_000, Deletes: tc.mode != core.ModeCopy}
			sink, err := local.New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			rec := &keyRecorder{limit: cfg.MaxChunkBytes}
			run := func(last int) {
				t.Helper()
				s, err := Open(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				r := &core.Runner{Source: s, Sink: sink, Encoder: rec,
					Options: core.Options{Job: "cut", Mode: tc.mode, ChunkSize: 20, Workers: 1, Readers: tc.readers}}
				if _, err := r.Run(ctx); err != nil {
					t.Fatal(err)
				}
				keys := slices.Sorted(slices.Values(rec.keys))
				if len(keys) != last || keys[0] != 1 || keys[last-1] != int64(last) || len(slices.Compact(keys)) != last {
					t.Fatalf("expected the rows 1 to %d once each, got %v", last, keys)
				}
			}
			run(200)
			if rec.cut < 5 {
				t.Fatalf("only %d chunks were cut short", rec.cut)
			}
			insert(201, 240)
			run(240)
		})
	}
}

// TestArchiveIntegration needs a disposable MySQL database, for example
// TP_TEST_MYSQL_DSN='root:test@tcp(127.0.0.1:3306)/test'.
func TestArchiveIntegration(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	base := Config{DSN: dsn, Table: "tp_test_orders", Key: "id", Where: "old = 1", Deletes: true}
	windowed, ordered, keepLast := base, base, base
	windowed.ScanWindow = 4
	ordered.OrderBy = "created"
	keepLast.ScanWindow = 1000
	keysOnly := func(c Config) Config { c.KeysOnly = true; return c }
	small := func(c Config) Config { c.MaxChunkBytes = 400; return c }

	for _, tc := range []struct {
		name     string
		cfg      Config
		keepLast bool
		archived int64
		readers  int
	}{
		{"unbounded key walk", base, false, 21, 1},
		{"windowed key walk", windowed, false, 21, 1},
		{"order by secondary index", ordered, false, 21, 1},
		{"highest key kept", keepLast, true, 20, 1},
		{"unbounded key walk, 3 readers", base, false, 21, 3},
		{"windowed key walk, 3 readers", windowed, false, 21, 3},
		{"order by secondary index, 3 readers", ordered, false, 21, 3},
		{"highest key kept, 3 readers", keepLast, true, 20, 3},
		{"purge, windowed key walk", keysOnly(windowed), false, 21, 1},
		{"purge, order by secondary index", keysOnly(ordered), false, 21, 1},
		{"purge, order by secondary index, 3 readers", keysOnly(ordered), false, 21, 3},
		{"purge, highest key kept", keysOnly(keepLast), true, 20, 1},
		{"two rows per chunk, windowed key walk", small(windowed), false, 21, 1},
		{"two rows per chunk, order by secondary index", small(ordered), false, 21, 1},
		{"two rows per chunk, order by secondary index, 3 readers", small(ordered), false, 21, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			setup, err := connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer setup.Close()
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := setup.ExecContext(ctx, q, args...); err != nil {
					t.Fatal(err)
				}
			}
			exec("DROP TABLE IF EXISTS tp_test_orders")
			exec(`CREATE TABLE tp_test_orders (
				id BIGINT UNSIGNED PRIMARY KEY, old TINYINT NOT NULL, price DECIMAL(20,4),
				ratio FLOAT, note TEXT, raw VARBINARY(8), created DATETIME(6) NOT NULL, KEY (created))`)
			defer exec("DROP TABLE tp_test_orders")
			// Many rows share a created value, so the cursor needs the key too.
			dates := []string{"2024-01-02 03:04:05.000001", "2023-01-02 03:04:05.000000"}
			for i := 1; i <= 25; i++ {
				exec("INSERT INTO tp_test_orders VALUES (?,?,?,?,?,?,?)",
					i, i%5 != 0, "1234567890.1234", 0.1, "héllo", []byte{0, 255}, dates[i%2])
			}
			exec("INSERT INTO tp_test_orders (id, old, created) VALUES (?, 1, ?)", uint64(math.MaxUint64), dates[0])

			s, err := Open(ctx, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if tc.keepLast {
				s.keepFrom = uint64(math.MaxUint64)
			}

			q, args, err := s.selectQuery(nil, nil, 1)
			if err != nil {
				t.Fatal(err)
			}
			first, err := s.query(ctx, q, args)
			if err != nil {
				t.Fatal(err)
			}
			want := []any{uint64(1), int64(1), "1234567890.1234", 0.1, "héllo", []byte{0, 255}, dates[1]}
			if tc.cfg.KeysOnly {
				want = []any{uint64(1)}
				if tc.cfg.OrderBy != "" {
					want = []any{dates[1], uint64(1)}
				}
			}
			if !reflect.DeepEqual(first.Rows[0], want) {
				t.Fatalf("got  %#v\nwant %#v", first.Rows[0], want)
			}

			sink, err := local.New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			mode := core.ModeArchive
			if tc.cfg.KeysOnly {
				mode = core.ModePurge
			}
			r := &core.Runner{Source: s, Sink: sink, Encoder: format.Parquet{},
				Options: core.Options{Job: "orders", Mode: mode, ChunkSize: 3, Workers: 3, Readers: tc.readers}}
			st, err := r.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if st.Rows != tc.archived || st.Deleted != tc.archived {
				t.Fatalf("unexpected state: %+v", st)
			}
			var left int64
			if err := setup.QueryRowContext(ctx, "SELECT COUNT(*) FROM tp_test_orders").Scan(&left); err != nil || left != 26-tc.archived {
				t.Fatalf("%d rows left, %v", left, err)
			}
		})
	}
}

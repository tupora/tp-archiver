package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
)

func TestSpreadOut(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys []any
		want bool
	}{
		{"no keys", nil, false},
		{"one key", []any{int64(5)}, false},
		{"adjacent", []any{uint64(3), uint64(1), uint64(2)}, false},
		{"every tenth", []any{int64(10), int64(20), int64(30)}, false},
		{"far apart, in any order", []any{uint64(90000), uint64(10), uint64(5000)}, true},
		{"adjacent, around zero", []any{int64(-1), int64(0), int64(1)}, false},
		{"far apart, around zero", []any{int64(5000), int64(-5000)}, true},
		{"widest range", []any{int64(math.MinInt64), int64(math.MaxInt64)}, true},
		{"text", []any{"a", "z"}, false},
	} {
		if got := spreadOut(tc.keys); got != tc.want {
			t.Errorf("%s: got %v", tc.name, got)
		}
	}
}

func TestLoadQuery(t *testing.T) {
	s := &Source{cfg: Config{Table: "t", Key: "id", Where: "a = 1", OrderBy: "at"}}
	keys := make([]any, 3, 10) // room that an append could write to
	copy(keys, []any{int64(7), int64(5), int64(9)})
	q, args := s.loadQuery(keys)
	want := "SELECT COUNT(*) FROM (SELECT `id` FROM `t` WHERE `id` IN (?,?,?) ORDER BY `id` DESC LIMIT ?) AS loaded"
	if q != want || !reflect.DeepEqual(args, []any{int64(7), int64(5), int64(9), 1}) {
		t.Errorf("got  %s %v\nwant %s", q, args, want)
	}
	if keys[:4][3] != nil {
		t.Error("the chunk's keys were changed")
	}
}

// slowLoads is a server that deletes rows at once, and takes a while to load
// them.
type slowLoads struct {
	driver.Conn
	takes            time.Duration
	loads, cancelled int
	loaded           atomic.Bool // whether the load has ended
}

// deletedRows is the result of a delete. Reading it before the load has ended is
// an error: the load may be using the connection of the delete by then, and
// database/sql would wait for that without a limit.
type deletedRows struct {
	driver.Result
	server *slowLoads
}

func (r deletedRows) RowsAffected() (int64, error) {
	if !r.server.loaded.Load() {
		return 0, errors.New("the result was read before the load ended")
	}
	return r.Result.RowsAffected()
}

func (c *slowLoads) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *slowLoads) Driver() driver.Driver                        { return nil }
func (c *slowLoads) Close() error                                 { return nil }

func (c *slowLoads) ExecContext(_ context.Context, _ string, keys []driver.NamedValue) (driver.Result, error) {
	return deletedRows{driver.RowsAffected(len(keys)), c}, nil
}

func (c *slowLoads) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.loads++
	defer c.loaded.Store(true)
	select {
	case <-ctx.Done():
		c.cancelled++
		return nil, ctx.Err()
	case <-time.After(c.takes):
		return nil, errors.New("the result does not matter")
	}
}

// TestLoadWait checks that a finished delete waits for its load, but not long,
// and that it does so before it reads its result.
func TestLoadWait(t *testing.T) {
	for _, tc := range []struct {
		name        string
		takes, want time.Duration
		cancelled   int
	}{
		{"short load", loadWait / 2, loadWait / 2, 0},
		{"hanging load", 24 * time.Hour, loadWait, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // the clock jumps ahead
				server := &slowLoads{takes: tc.takes}
				s := &Source{cfg: Config{Table: "t", Key: "id"}, db: sql.OpenDB(server), loadAhead: true, keyParam: "?"}
				defer s.Close()
				start := time.Now()
				n, err := s.DeleteChunk(t.Context(), &core.Chunk{Keys: []any{int64(1), int64(5000)}})
				if n != 2 || err != nil {
					t.Errorf("deleted %d rows, want 2 (%v)", n, err)
				}
				if got := time.Since(start); got != tc.want {
					t.Errorf("took %s, want %s", got, tc.want)
				}
				if server.loads != 1 || server.cancelled != tc.cancelled {
					t.Errorf("got %d loads, %d of them cancelled", server.loads, server.cancelled)
				}
			})
		})
	}
}

// TestLoadRows checks on MySQL that a purge loads rows ahead of its deletes
// only when they are spread out, and that it deletes the same rows either way.
// See TestArchiveIntegration.
func TestLoadRows(t *testing.T) {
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

	for _, tc := range []struct {
		name string
		step int // distance between keys
		load bool
		want int // how often rows are loaded
	}{
		{"spread out", 1000, true, 5},
		{"spread out, turned off", 1000, false, 0},
		{"adjacent", 1, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const table = "tp_test_load"
			for _, q := range []string{
				"DROP TABLE IF EXISTS " + table,
				"CREATE TABLE " + table + " (id BIGINT PRIMARY KEY, at DATETIME NOT NULL, KEY (at))",
				fmt.Sprintf(`INSERT INTO %s WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 100)
					SELECT n * %d, '2024-01-01' + INTERVAL n DAY FROM s`, table, tc.step),
			} {
				if _, err := db.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			defer db.ExecContext(ctx, "DROP TABLE "+table)
			// This counts the queries of all connections, but not itself.
			selects := func() (n int) {
				t.Helper()
				if err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Com_select'").Scan(new(string), &n); err != nil {
					t.Fatal(err)
				}
				return n
			}

			s, err := Open(ctx, Config{DSN: dsn, Table: table, Key: "id", Where: "at <= '2024-01-01' + INTERVAL 45 DAY",
				OrderBy: "at", Deletes: true, Purge: true, KeysOnly: true, LoadRows: tc.load})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			var pool int64
			if err := db.QueryRowContext(ctx, "SELECT @@innodb_buffer_pool_size").Scan(&pool); err != nil {
				t.Fatal(err)
			}
			if want := tc.load && pool >= minLoadPool; s.loadAhead != want {
				t.Fatalf("loading ahead is %v with a buffer pool of %d bytes", s.loadAhead, pool)
			}
			s.loadAhead = tc.load // the test server may have little memory

			// The rows themselves have to be read, not another index.
			keys := []any{int64(3 * tc.step), int64(1 * tc.step), int64(2 * tc.step), int64(4 * tc.step)}
			q, args := s.loadQuery(keys)
			var n int
			if err := db.QueryRowContext(ctx, q, args...).Scan(&n); err != nil || n != 2 {
				t.Fatalf("loaded %d rows, want 2 (%v)", n, err)
			}
			plan, err := s.query(ctx, "EXPLAIN "+q, args)
			if err != nil {
				t.Fatal(err)
			}
			byPrimary := false
			for _, row := range plan.Rows {
				key, err := position(&core.Chunk{Columns: plan.Columns}, "key")
				if err != nil {
					t.Fatal(err)
				}
				byPrimary = byPrimary || row[key] == "PRIMARY"
			}
			if !byPrimary {
				t.Fatalf("the plan does not use the primary key: %v", plan.Rows)
			}

			before := selects()
			r := &core.Runner{Source: s, Options: core.Options{Job: "load", Mode: core.ModePurge, ChunkSize: 10, Workers: 1}}
			st, err := r.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			loads := selects() - before - 6 // five chunks, and the read that finds no more
			var left, lowest int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*), MIN(id) FROM "+table).Scan(&left, &lowest); err != nil {
				t.Fatal(err)
			}
			if st.Deleted != 45 || left != 55 || lowest != 46*tc.step {
				t.Fatalf("deleted %d rows, %d left from %d", st.Deleted, left, lowest)
			}
			if loads != tc.want {
				t.Fatalf("loaded rows %d times, want %d", loads, tc.want)
			}
		})
	}
}

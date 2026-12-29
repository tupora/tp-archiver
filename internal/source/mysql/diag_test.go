package mysql

// Diagnostic only. Not for the final branch.

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
)

// hangingProxy passes connections on to addr. A connection that sends a query
// for loading rows hangs from then on, but stays open.
func hangingProxy(t *testing.T, addr string, hung *atomic.Int64) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", addr)
			if err != nil {
				client.Close()
				continue
			}
			go func() {
				buf := make([]byte, 1<<16)
				for {
					n, err := server.Read(buf)
					if err != nil {
						client.Close()
						return
					}
					client.Write(buf[:n])
				}
			}()
			go func() {
				defer server.Close()
				buf := make([]byte, 1<<16)
				hangs := false
				for {
					n, err := client.Read(buf)
					if err != nil {
						return
					}
					if !hangs && bytes.Contains(buf[:n], []byte("AS loaded")) {
						hangs = true
						hung.Add(1)
					}
					if !hangs {
						server.Write(buf[:n])
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

func diagTable(t *testing.T, dsn string) (left func() (n, wrong int)) {
	ctx := context.Background()
	db, err := connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, q := range []string{
		"DROP TABLE IF EXISTS tp_test_diag",
		"CREATE TABLE tp_test_diag (id BIGINT PRIMARY KEY, at DATETIME NOT NULL, KEY (at))",
		`INSERT INTO tp_test_diag WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 100)
			SELECT n * 1000, '2024-01-01' + INTERVAL n DAY FROM s`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return func() (n, wrong int) {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), 55 - COALESCE(SUM(id > 45000), 0) FROM tp_test_diag").Scan(&n, &wrong); err != nil {
			t.Fatal(err)
		}
		return n, wrong
	}
}

func diagPurge(t *testing.T, dsn string) (core.State, error) {
	s, err := Open(context.Background(), Config{DSN: dsn, Table: "tp_test_diag", Key: "id", Where: "at <= '2024-01-01' + INTERVAL 45 DAY",
		OrderBy: "at", Deletes: true, Purge: true, KeysOnly: true, LoadRows: true})
	if err != nil {
		return core.State{}, err
	}
	defer s.Close()
	s.loadAhead = true
	r := &core.Runner{Source: s, Options: core.Options{Job: "diag", Mode: core.ModePurge, ChunkSize: 10, Workers: 1}}
	return r.Run(context.Background())
}

func TestDiagHangingLoad(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("no server")
	}
	for _, interpolate := range []bool{false, true} {
		left := diagTable(t, dsn)
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			t.Fatal(err)
		}
		var hung atomic.Int64
		cfg.Addr = hangingProxy(t, cfg.Addr, &hung)
		cfg.InterpolateParams = interpolate
		start := time.Now()
		st, err := diagPurge(t, cfg.FormatDSN())
		n, wrong := left()
		t.Logf("DIAG hanging load, interpolate %v: %s, %d connections hung, deleted %d, %d left, %d wrong, error %v",
			interpolate, time.Since(start).Round(time.Millisecond), hung.Load(), st.Deleted, n, wrong, err)
		if err != nil || st.Deleted != 45 || n != 55 || wrong != 0 || hung.Load() != 5 {
			t.Error("unexpected result")
		}
	}
}

func TestDiagConnectionLimit(t *testing.T) {
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("no server")
	}
	db, err := connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for limit := 2; limit <= 3; limit++ {
		failed := 0
		var last error
		for range 20 {
			left := diagTable(t, dsn)
			for _, q := range []string{
				"DROP USER IF EXISTS tp_diag",
				fmt.Sprintf("CREATE USER tp_diag IDENTIFIED BY 'test' WITH MAX_USER_CONNECTIONS %d", limit),
				"GRANT ALL ON *.* TO tp_diag",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := mysql.ParseDSN(dsn)
			if err != nil {
				t.Fatal(err)
			}
			cfg.User, cfg.Passwd = "tp_diag", "test"
			st, err := diagPurge(t, cfg.FormatDSN())
			n, wrong := left()
			if err != nil {
				failed, last = failed+1, err
			}
			if wrong != 0 || (err == nil && (st.Deleted != 45 || n != 55)) {
				t.Errorf("deleted %d, %d left, %d wrong, error %v", st.Deleted, n, wrong, err)
			}
		}
		t.Logf("DIAG limit of %d connections: %d of 20 jobs failed, last error: %v", limit, failed, last)
	}
}

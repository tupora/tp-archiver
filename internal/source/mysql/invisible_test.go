package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// invisibleTestDB connects to the test server with a single connection, so that
// session variables apply to later statements. It skips the test on servers
// without invisible columns. See TestArchiveIntegration.
func invisibleTestDB(t *testing.T) (db *sql.DB, dsn string, exec func(string)) {
	t.Helper()
	dsn = os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	db, err := connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	exec = func(q string) {
		t.Helper()
		if _, err := db.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var version string
	if err := db.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(version, "5.") {
		t.Skip("no invisible columns in " + version)
	}
	exec("DROP TABLE IF EXISTS tp_test_invisible")
	t.Cleanup(func() { exec("DROP TABLE IF EXISTS tp_test_invisible") })
	return db, dsn, exec
}

// TestInvisibleColumns checks on MySQL that a row is only deleted when the
// archive holds all its columns, including those that SELECT * leaves out.
func TestInvisibleColumns(t *testing.T) {
	const generate = "SET SESSION sql_generate_invisible_primary_key = ON"
	for _, tc := range []struct {
		name  string
		needs string // a statement that fails with "unknown variable" on servers without the feature
		table string
		key   string
		param string    // set to OFF in the job's DSN
		mode  core.Mode // archive if empty
		want  string
	}{
		{name: "invisible", table: "(id INT PRIMARY KEY, secret INT INVISIBLE, a INT)", key: "id",
			want: `{"id":1,"a":2,"secret":3}`},
		{name: "quoted name", table: "(id INT PRIMARY KEY, secret INT, a INT, `x``y` INT INVISIBLE DEFAULT 4)", key: "id",
			want: "{\"id\":1,\"secret\":3,\"a\":2,\"x`y\":4}"},
		{name: "generated", table: "(id INT PRIMARY KEY, a INT, secret INT, s INT AS (a + 1) STORED INVISIBLE, v INT AS (a + 2) VIRTUAL INVISIBLE)", key: "id",
			want: `{"id":1,"a":2,"secret":3,"s":3,"v":4}`},
		{name: "invisible key", table: "(id INT INVISIBLE DEFAULT 0 PRIMARY KEY, a INT, secret INT)", key: "id",
			want: `{"a":2,"secret":3,"id":1}`},
		{name: "generated primary key", needs: generate, table: "(id INT, a INT, secret INT)", key: "my_row_id",
			want: `{"id":1,"a":2,"secret":3,"my_row_id":1}`},
		{name: "generated primary key, another key used", needs: generate, table: "(id INT UNIQUE, a INT, secret INT)", key: "id",
			want: `{"id":1,"a":2,"secret":3,"my_row_id":1}`},
		{name: "generated primary key, hidden by the server", needs: generate, table: "(id INT UNIQUE, a INT, secret INT INVISIBLE)", key: "id",
			param: "show_gipk_in_create_table_and_information_schema",
			want:  `{"id":1,"a":2,"my_row_id":1,"secret":3}`},
		{name: "visible column with the generated key's name", table: "(id INT PRIMARY KEY, a INT, secret INT, my_row_id INT DEFAULT 5)", key: "id",
			want: `{"id":1,"a":2,"secret":3,"my_row_id":5}`},
		{name: "purge", mode: core.ModePurge, table: "(id INT INVISIBLE DEFAULT 0 PRIMARY KEY, a INT, secret INT INVISIBLE)", key: "id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, dsn, exec := invisibleTestDB(t)
			if tc.needs != "" {
				_, err := db.ExecContext(ctx, tc.needs)
				if myErr := (*mysql.MySQLError)(nil); errors.As(err, &myErr) && myErr.Number == 1193 {
					t.Skip(err)
				} else if err != nil {
					t.Fatal(err)
				}
			}
			exec("CREATE TABLE tp_test_invisible " + tc.table)
			exec("INSERT INTO tp_test_invisible (id, a, secret) VALUES (1, 2, 3)")
			if tc.param != "" {
				cfg, err := mysql.ParseDSN(dsn)
				if err != nil {
					t.Fatal(err)
				}
				cfg.Params = map[string]string{tc.param: "OFF"}
				dsn = cfg.FormatDSN()
			}

			s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_invisible", Key: tc.key, ScanWindow: 100, Deletes: true, Purge: tc.mode == core.ModePurge})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			sink, err := local.New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			r := &core.Runner{Source: s, Sink: sink, Encoder: format.JSONL{},
				Options: core.Options{Job: "job", Mode: cmp.Or(tc.mode, core.ModeArchive), ChunkSize: 10}}
			st, err := r.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if st.Deleted != 1 {
				t.Fatalf("deleted %d rows", st.Deleted)
			}
			if tc.mode == core.ModePurge {
				return
			}
			var got strings.Builder
			if err := sink.Get(ctx, "job/chunk-00000000.jsonl", &got); err != nil {
				t.Fatal(err)
			}
			if strings.TrimSpace(got.String()) != tc.want {
				t.Errorf("the row was deleted, but archived as\n%swant\n%s", got.String(), tc.want)
			}
		})
	}
}

// TestColumnGrants checks on MySQL that a user who may read only some columns,
// and so cannot see that there are others, can purge but not archive.
func TestColumnGrants(t *testing.T) {
	ctx := context.Background()
	db, dsn, exec := invisibleTestDB(t)
	exec("CREATE TABLE tp_test_invisible (id INT PRIMARY KEY, a INT, secret INT INVISIBLE)")
	exec("INSERT INTO tp_test_invisible (id, a, secret) VALUES (1, 2, 3)")
	exec("DROP USER IF EXISTS tp_test_grants")
	exec("CREATE USER tp_test_grants IDENTIFIED BY 'test'")
	defer exec("DROP USER tp_test_grants")
	exec("GRANT PROCESS ON *.* TO tp_test_grants")                                               // to see all foreign keys
	exec("GRANT SELECT (id, a), UPDATE (secret), DELETE ON tp_test_invisible TO tp_test_grants") // UPDATE shows the user that secret exists
	user, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	user.User, user.Passwd = "tp_test_grants", "test"

	read := func(purge bool) (*Source, *core.Chunk, error) {
		s, err := Open(ctx, Config{DSN: user.FormatDSN(), Table: "tp_test_invisible", Key: "id", Deletes: true, Purge: purge})
		if err != nil {
			return nil, nil, err
		}
		t.Cleanup(func() { s.Close() })
		c, err := s.ReadChunk(ctx, nil, 10)
		return s, c, err
	}
	_, c, err := read(false)
	// MariaDB 10.6 refuses SELECT * with error 1142 instead.
	if err == nil || !strings.Contains(err.Error(), "may be hidden") && !serverError(err, 1142) {
		t.Fatalf("got the chunk %v and the error %v", c, err)
	}
	t.Log(err)

	var version string
	if err := db.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(version, "MariaDB") {
		return // it does not allow SELECT * for this user
	}
	s, c, err := read(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.DeleteChunk(ctx, c); err != nil || n != 1 {
		t.Fatalf("purged %d rows, %v", n, err)
	}
}

// TestInvisibleColumnsChange checks on MySQL that a change to the table during
// a run applies to the very next chunk.
func TestInvisibleColumnsChange(t *testing.T) {
	ctx := context.Background()
	_, dsn, exec := invisibleTestDB(t)
	exec("CREATE TABLE tp_test_invisible (id INT PRIMARY KEY, a INT)")
	exec("INSERT INTO tp_test_invisible VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)")
	s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_invisible", Key: "id", Deletes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var cursor any
	for _, step := range []struct {
		change string
		want   []string
	}{
		{"", []string{"id", "a"}},
		{"ALTER TABLE tp_test_invisible ADD late INT INVISIBLE DEFAULT 7", []string{"id", "a", "late"}},
		{"ALTER TABLE tp_test_invisible ADD later INT DEFAULT 8", []string{"id", "a", "later", "late"}},
		{"ALTER TABLE tp_test_invisible MODIFY late INT DEFAULT 7", []string{"id", "a", "late", "later"}},
		{"ALTER TABLE tp_test_invisible ADD gone INT INVISIBLE", []string{"id", "a", "late", "later", "gone"}},
		{"ALTER TABLE tp_test_invisible DROP gone", []string{"id", "a", "late", "later"}},
	} {
		if step.change != "" {
			exec(step.change)
		}
		c, err := s.ReadChunk(ctx, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		cursor = c.Cursor
		var got []string
		for _, col := range c.Columns {
			got = append(got, col.Name)
		}
		if !reflect.DeepEqual(got, step.want) {
			t.Errorf("after %q: got columns %v, want %v", step.change, got, step.want)
		}
	}
}

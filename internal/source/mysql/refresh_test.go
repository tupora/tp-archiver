package mysql

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
)

// The tests here change something on the server during a run that must not be
// taken for an ordinary change of the table's columns.

// TestKeyHiddenDuringRun turns off the listing of MySQL's generated primary key
// for new connections. The column still exists, so it has to be archived.
func TestKeyHiddenDuringRun(t *testing.T) {
	const setting = "show_gipk_in_create_table_and_information_schema"
	ctx := context.Background()
	db, dsn, exec := invisibleTestDB(t)
	_, err := db.ExecContext(ctx, "SET SESSION sql_generate_invisible_primary_key = ON")
	if myErr := (*mysql.MySQLError)(nil); errors.As(err, &myErr) && myErr.Number == 1193 {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	exec("CREATE TABLE tp_test_invisible (id INT UNIQUE, a INT)")
	exec("INSERT INTO tp_test_invisible (id, a) VALUES (1, 1), (2, 2)")
	s, err := Open(ctx, Config{DSN: dsn, Table: "tp_test_invisible", Key: "id", Deletes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first, err := s.ReadChunk(ctx, nil, 1)
	if err != nil {
		t.Fatal(err)
	}

	defer exec("SET GLOBAL " + setting + " = ON")
	exec("SET GLOBAL " + setting + " = OFF")
	s.db.SetMaxIdleConns(-1) // the next query needs a new connection
	if cols, err := s.describe(ctx); err != nil {
		t.Fatal(err)
	} else if _, listed := find(cols, generatedKey); listed {
		t.Fatal("the server still lists the generated key")
	}
	second, err := s.ReadChunk(ctx, first.Cursor, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []*core.Chunk{first, second} {
		if !slices.ContainsFunc(c.Columns, func(c core.Column) bool { return c.Name == generatedKey }) {
			t.Errorf("read the columns %v, without the generated key", c.Columns)
		}
	}
}

// TestGrantsNarrowedDuringRun takes away the right to one column after a job
// has started. The server then no longer lists it.
func TestGrantsNarrowedDuringRun(t *testing.T) {
	ctx := context.Background()
	_, dsn, exec := invisibleTestDB(t)
	exec("CREATE TABLE tp_test_invisible (id INT PRIMARY KEY, a INT, secret INT INVISIBLE)")
	exec("INSERT INTO tp_test_invisible (id, a, secret) VALUES (1, 2, 3)")
	exec("DROP USER IF EXISTS tp_test_grants")
	exec("CREATE USER tp_test_grants IDENTIFIED BY 'test'")
	defer exec("DROP USER tp_test_grants")
	exec("GRANT PROCESS ON *.* TO tp_test_grants") // to see all foreign keys
	exec("GRANT SELECT, DELETE ON tp_test_invisible TO tp_test_grants")
	user, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	user.User, user.Passwd = "tp_test_grants", "test"
	s, err := Open(ctx, Config{DSN: user.FormatDSN(), Table: "tp_test_invisible", Key: "id", Deletes: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	exec("REVOKE SELECT ON tp_test_invisible FROM tp_test_grants")
	exec("GRANT SELECT (id, a) ON tp_test_invisible TO tp_test_grants")
	// This is what a reader does after a query that was still allowed. MariaDB
	// 10.6 only refuses the next query.
	if _, err = s.refresh(ctx); err == nil {
		_, err = s.ReadChunk(ctx, nil, 1)
	}
	if err == nil {
		t.Fatalf("read only the columns %v, without an error", s.columns)
	}
}

// TestKeyTypeChangedDuringRun changes the scale of a DECIMAL key. Deletes were
// prepared for the old one, and would round 1.2360 to the key of another row.
func TestKeyTypeChangedDuringRun(t *testing.T) {
	ctx := context.Background()
	_, dsn, exec := exactTable(t, "k DECIMAL(10,2) PRIMARY KEY")
	exec("INSERT INTO tp_test_exact VALUES (1), (1.24), (2)")
	s := openExact(t, Config{DSN: dsn, Key: "k", Deletes: true})
	c, err := s.ReadChunk(ctx, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	exec("ALTER TABLE tp_test_exact MODIFY k DECIMAL(10,4)")
	exec("INSERT INTO tp_test_exact VALUES (1.2360)")
	if c, err := s.ReadChunk(ctx, c.Cursor, 1); err == nil || !strings.Contains(err.Error(), "was changed") {
		t.Fatalf("got the chunk %v and the error %v", c, err)
	}
}

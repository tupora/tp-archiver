package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// The tests named TestExactReferences check that a row stays while another one
// refers to it through a foreign key. See exact_test.go for the name.

// refsDB is an empty database for the source table of a test. Its name needs
// quotes. There is another empty one, named otherRefs, for child tables.
type refsDB struct {
	*testing.T
	*sql.DB
	dsn string
}

const (
	refsName  = "tp-test refs/1.é"
	otherRefs = "tp_test_refs2"
)

func newRefsDB(t *testing.T) *refsDB {
	t.Helper()
	dsn := os.Getenv("TP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TP_TEST_MYSQL_DSN is not set")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	drop := func() {
		for _, name := range []string{otherRefs, refsName} {
			if _, err := admin.Exec("DROP DATABASE IF EXISTS " + quote(name)); err != nil {
				t.Error(err)
			}
		}
	}
	drop()
	t.Cleanup(drop)
	for _, name := range []string{refsName, otherRefs} {
		if _, err := admin.Exec("CREATE DATABASE " + quote(name)); err != nil {
			t.Fatal(err)
		}
	}
	cfg.DBName = refsName
	r := &refsDB{T: t, dsn: cfg.FormatDSN()}
	if r.DB, err = connect(context.Background(), r.dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func (r *refsDB) exec(q string, args ...any) {
	r.Helper()
	if _, err := r.Exec(q, args...); err != nil {
		r.Fatalf("%s: %v", q, err)
	}
}

// all returns the rows of a query as text.
func (r *refsDB) all(q string) []string {
	r.Helper()
	rows, err := r.Query(q)
	if err != nil {
		r.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		r.Fatal(err)
	}
	var all []string
	for rows.Next() {
		vals, ptrs := make([]sql.NullString, len(cols)), make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			r.Fatal(err)
		}
		texts := make([]string, len(cols))
		for i, v := range vals {
			texts[i] = v.String
			if !v.Valid {
				texts[i] = "NULL"
			}
		}
		all = append(all, strings.Join(texts, " "))
	}
	return all
}

func (r *refsDB) want(q string, want ...string) {
	r.Helper()
	if got := r.all(q); !slices.Equal(got, want) {
		r.Fatalf("%s: got %q, want %q", q, got, want)
	}
}

// limitedUser creates the user tp_test_refs without any rights, and returns the DSN
// to connect as it.
func (r *refsDB) limitedUser() string {
	r.Helper()
	cfg, err := mysql.ParseDSN(r.dsn)
	if err != nil {
		r.Fatal(err)
	}
	cfg.User, cfg.Passwd = "tp_test_refs", "test"
	r.exec("DROP USER IF EXISTS tp_test_refs")
	r.exec("CREATE USER tp_test_refs IDENTIFIED BY 'test'")
	r.Cleanup(func() { r.exec("DROP USER tp_test_refs") })
	return cfg.FormatDSN()
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func (r *refsDB) open(cfg Config) *Source {
	r.Helper()
	cfg.DSN, cfg.Deletes, cfg.Logger = cmpOr(cfg.DSN, r.dsn), true, quiet
	s, err := Open(context.Background(), cfg)
	if err != nil {
		r.Fatal(err)
	}
	r.Cleanup(func() { s.Close() })
	s.keepFrom = nil // servers differ in this, see TestExactHighestKeyKept
	return s
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// run runs a whole job and checks how many rows it takes.
func (r *refsDB) run(cfg Config, workers, readers int, want int64) {
	r.Helper()
	s := r.open(cfg)
	sink, err := local.New(r.TempDir())
	if err != nil {
		r.Fatal(err)
	}
	mode := core.ModeArchive
	if cfg.Purge {
		mode = core.ModePurge
	}
	st, err := (&core.Runner{Source: s, Sink: sink, Encoder: format.JSONL{}, Options: core.Options{
		Job: "refs", Mode: mode, ChunkSize: 7, Workers: workers, Readers: readers, Logger: quiet}}).Run(context.Background())
	if err != nil {
		r.Fatal(err)
	}
	if st.Rows != want || st.Deleted != want {
		r.Fatalf("read %d rows and deleted %d, want %d", st.Rows, st.Deleted, want)
	}
}

func values(from, to int, row string) string {
	var rows []string
	for n := from; n <= to; n++ {
		rows = append(rows, "("+strings.ReplaceAll(row, "?", fmt.Sprint(n))+")")
	}
	return strings.Join(rows, ",")
}

// TestExactReferences runs whole jobs on a table with children in two databases.
// Whatever the foreign keys do on a delete, no child may be deleted or changed,
// and rows without children are taken.
func TestExactReferences(t *testing.T) {
	r := newRefsDB(t)
	for _, action := range []string{"CASCADE", "SET NULL", "RESTRICT", "NO ACTION"} {
		for _, tc := range []struct {
			name             string
			cfg              Config
			workers, readers int
		}{
			{"archive", Config{ScanWindow: 30}, 1, 1},
			{"archive, 4 workers, 3 readers", Config{ScanWindow: 30, MaxChunkBytes: 700}, 4, 3},
			{"archive, order_by", Config{OrderBy: "at"}, 1, 1},
			{"archive, order_by, 4 workers, 3 readers", Config{OrderBy: "at"}, 4, 3},
			{"purge", Config{ScanWindow: 30, Purge: true}, 4, 1},
			{"purge, order_by", Config{OrderBy: "at", KeysOnly: true, Purge: true}, 1, 1},
			{"purge, order_by, 4 workers, 3 readers", Config{OrderBy: "at", KeysOnly: true, Purge: true}, 4, 3},
		} {
			t.Run(action+", "+tc.name, func(t *testing.T) {
				r := &refsDB{T: t, DB: r.DB, dsn: r.dsn}
				r.exec("DROP TABLE IF EXISTS " + otherRefs + ".far, near, parents")
				r.exec("CREATE TABLE parents (id INT PRIMARY KEY, at DATETIME NOT NULL, code INT NOT NULL UNIQUE, KEY (at)) ENGINE=InnoDB")
				// Two foreign keys from one table, and one to another column than the key.
				r.exec(`CREATE TABLE near (id INT PRIMARY KEY, a INT, b INT,
					FOREIGN KEY (a) REFERENCES parents (id) ON DELETE ` + action + `,
					FOREIGN KEY (b) REFERENCES parents (id) ON DELETE ` + action + `) ENGINE=InnoDB`)
				r.exec("CREATE TABLE " + otherRefs + ".far (id INT PRIMARY KEY, code INT, FOREIGN KEY (code) REFERENCES " +
					quote(refsName) + ".parents (code) ON DELETE " + action + ") ENGINE=InnoDB")
				r.exec("INSERT INTO parents VALUES " + values(1, 150, "?, '2024-01-01' + INTERVAL ? DIV 4 DAY, ? + 1000"))
				r.exec("INSERT INTO near VALUES (1, 10, NULL), (2, 10, 11), (3, NULL, NULL), (4, 140, 12)")
				r.exec("INSERT INTO " + otherRefs + ".far VALUES (1, 1020), (2, NULL), (3, 1120), (4, 1140)")
				near, far := r.all("SELECT * FROM near"), r.all("SELECT * FROM "+otherRefs+".far")

				cfg := tc.cfg
				cfg.Table, cfg.Key, cfg.Where = "parents", "id", "id <= 130"
				r.run(cfg, tc.workers, tc.readers, 125)
				r.want("SELECT id FROM parents WHERE id <= 130 ORDER BY id", "10", "11", "12", "20", "120")
				r.want("SELECT * FROM near", near...)
				r.want("SELECT * FROM "+otherRefs+".far", far...)

				// The rest is taken once nothing refers to it.
				r.exec("DELETE FROM near WHERE id = 1")
				r.exec("DELETE FROM near WHERE id = 2")
				r.exec("UPDATE " + otherRefs + ".far SET code = 1012 WHERE id = 1")
				r.run(cfg, tc.workers, tc.readers, 3)
				r.want("SELECT id FROM parents WHERE id <= 130 ORDER BY id", "12", "120")
			})
		}
	}
}

// TestExactReferencesColumns has foreign keys to other columns than the key, and
// tables that were changed after they were created.
func TestExactReferencesColumns(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup []string // creates the table t with the key id, and at least one child
		left  []string
	}{
		{"composite, with NULLs", []string{
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, y VARCHAR(9) CHARACTER SET latin1, UNIQUE (x, y)) ENGINE=InnoDB",
			"CREATE TABLE c (n INT PRIMARY KEY, a INT, b VARCHAR(20) CHARACTER SET latin1, FOREIGN KEY (a, b) REFERENCES t (x, y) ON DELETE CASCADE) ENGINE=InnoDB",
			"INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a'), (4, NULL, 'a'), (5, 3, NULL)",
			"INSERT INTO c VALUES (1, 1, 'b'), (2, NULL, 'a'), (3, 3, NULL), (4, 2, NULL)",
		}, []string{"2"}},
		{"part of the primary key", []string{
			"CREATE TABLE t (tenant INT, id INT UNIQUE, PRIMARY KEY (tenant, id)) ENGINE=InnoDB",
			"CREATE TABLE c (n INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES t (tenant, id) ON DELETE CASCADE) ENGINE=InnoDB",
			"INSERT INTO t VALUES (1, 1), (1, 2), (2, 3)",
			"INSERT INTO c VALUES (1, 1, 2), (2, 1, NULL)",
		}, []string{"2"}},
		{"text in another character set", []string{
			"CREATE TABLE t (id VARCHAR(9) CHARACTER SET cp1251 COLLATE cp1251_general_ci PRIMARY KEY) ENGINE=InnoDB",
			"CREATE TABLE c (n INT PRIMARY KEY, a VARCHAR(20) CHARACTER SET cp1251 COLLATE cp1251_general_ci, FOREIGN KEY (a) REFERENCES t (id) ON DELETE CASCADE) ENGINE=InnoDB",
			"INSERT INTO t VALUES ('Ёлка'), ('Мир'), ('сосна'), ('Pine')",
			"INSERT INTO c VALUES (1, 'мир'), (2, 'pine')",
		}, []string{"Pine", "Мир"}},
		{"text with the default collation", []string{
			"CREATE TABLE t (id INT PRIMARY KEY, x VARCHAR(9) UNIQUE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			"CREATE TABLE c (n INT PRIMARY KEY, a VARCHAR(9), FOREIGN KEY (a) REFERENCES t (x) ON DELETE SET NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			"INSERT INTO t VALUES (1, 'é'), (2, 'b'), (3, '日😀')",
			"INSERT INTO c VALUES (1, 'E'), (2, '日😀')",
		}, []string{"1", "3"}},
		{"DECIMAL and DATETIME", []string{
			"CREATE TABLE t (id DECIMAL(20,4) PRIMARY KEY, x DATETIME(3) UNIQUE) ENGINE=InnoDB",
			"CREATE TABLE c (n INT PRIMARY KEY, a DECIMAL(20,4), b DATETIME(3), FOREIGN KEY (a) REFERENCES t (id) ON DELETE CASCADE, FOREIGN KEY (b) REFERENCES t (x) ON DELETE CASCADE) ENGINE=InnoDB",
			"INSERT INTO t VALUES (1000000000000000.0001, '2024-01-01 00:00:00.001'), (1000000000000000.0002, '2024-01-01 00:00:00.002'), (1000000000000000.0003, NULL)",
			"INSERT INTO c VALUES (1, 1000000000000000.0001, NULL), (2, NULL, '2024-01-01 00:00:00.002')",
		}, []string{"1000000000000000.0001", "1000000000000000.0002"}},
		{"itself, ON DELETE CASCADE", []string{
			"CREATE TABLE t (id INT PRIMARY KEY, up INT, FOREIGN KEY (up) REFERENCES t (id) ON DELETE CASCADE) ENGINE=InnoDB",
			// 1 has a grandchild outside where, 5 refers to itself, 6 and 7 to each other.
			"INSERT INTO t VALUES (1, NULL), (2, 1), (103, 2), (4, 1), (5, 5), (6, NULL), (7, 6)",
			"UPDATE t SET up = 7 WHERE id = 6",
		}, []string{"1", "2", "6", "7", "103"}},
		{"itself, RESTRICT", []string{
			"CREATE TABLE t (id INT PRIMARY KEY, up INT, FOREIGN KEY (up) REFERENCES t (id)) ENGINE=InnoDB",
			// The server refuses to delete a row that refers to itself.
			"INSERT INTO t VALUES (1, NULL), (102, 1), (4, 1), (5, 5)",
		}, []string{"1", "5", "102"}},
		{"unusual names", []string{
			"CREATE TABLE t (id INT PRIMARY KEY, `x ``-/.é` INT UNIQUE) ENGINE=InnoDB",
			"CREATE TABLE `c ``-/.日é?$` (n INT PRIMARY KEY, `a b/.` INT, CONSTRAINT `fk/é.` FOREIGN KEY (`a b/.`) REFERENCES t (`x ``-/.é`) ON DELETE CASCADE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			"CREATE TABLE `Order` (n INT PRIMARY KEY, `select` INT, FOREIGN KEY (`select`) REFERENCES t (id) ON DELETE CASCADE) ENGINE=InnoDB",
			"INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
			"INSERT INTO `c ``-/.日é?$` VALUES (1, 10)",
			"INSERT INTO `Order` VALUES (1, 3)",
		}, []string{"1", "3"}},
		{"changed tables", []string{
			"CREATE TABLE t0 (id0 INT, x INT) ENGINE=InnoDB",
			"CREATE TABLE c0 (n INT PRIMARY KEY, a0 INT, b INT) ENGINE=InnoDB",
			"ALTER TABLE t0 ADD PRIMARY KEY (id0), ADD UNIQUE (x)",
			"ALTER TABLE c0 ADD CONSTRAINT first_key FOREIGN KEY (a0) REFERENCES t0 (id0) ON DELETE CASCADE",
			"ALTER TABLE c0 ADD CONSTRAINT gone FOREIGN KEY (b) REFERENCES t0 (id0) ON DELETE CASCADE",
			"ALTER TABLE c0 DROP FOREIGN KEY gone",
			"ALTER TABLE t0 CHANGE id0 id INT NOT NULL",
			"ALTER TABLE c0 CHANGE a0 a INT",
			"RENAME TABLE t0 TO t",
			"RENAME TABLE c0 TO c",
			"ALTER TABLE c ENGINE=InnoDB, ALGORITHM=COPY",
			"ALTER TABLE c ADD CONSTRAINT second_key FOREIGN KEY (b) REFERENCES t (x) ON DELETE CASCADE",
			"INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
			"INSERT INTO c VALUES (1, 1, 30)",
		}, []string{"1", "3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRefsDB(t)
			for _, q := range tc.setup {
				r.exec(q)
			}
			var before []string
			for _, table := range r.all("SHOW TABLES") {
				if table != "t" {
					before = append(before, r.all("SELECT * FROM "+quote(table))...)
				}
			}
			for range 4 { // each run takes one more level of the tree
				s := r.open(Config{Table: "t", Key: "id", Where: "id NOT LIKE '10_'", ScanWindow: 2})
				var cursor any
				for {
					c, err := s.ReadChunk(context.Background(), cursor, 3)
					if err != nil {
						t.Fatal(err)
					}
					if c == nil {
						break
					}
					if n, err := s.DeleteChunk(context.Background(), c); err != nil || n != int64(c.Len()) {
						t.Fatalf("deleted %d of %v, %v", n, c.Keys, err)
					}
					cursor = c.Cursor
				}
			}
			r.want("SELECT id FROM t ORDER BY id", tc.left...)
			var after []string
			for _, table := range r.all("SHOW TABLES") {
				if table != "t" {
					after = append(after, r.all("SELECT * FROM "+quote(table))...)
				}
			}
			if !slices.Equal(before, after) {
				t.Errorf("child rows changed from %q to %q", before, after)
			}
		})
	}
}

// sharedValues has two parents with the value that a child refers to. MySQL 8.4
// allows that only with an extra setting.
func (r *refsDB) sharedValues() {
	r.Helper()
	conn, err := r.Conn(context.Background())
	if err != nil {
		r.Fatal(err)
	}
	defer conn.Close()
	conn.ExecContext(context.Background(), "SET SESSION restrict_fk_on_non_standard_key = OFF") // others do not know it
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, x INT NOT NULL, KEY (x)) ENGINE=InnoDB",
		"CREATE TABLE c (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES t (x) ON DELETE CASCADE) ENGINE=InnoDB",
		"INSERT INTO t VALUES (1, 1), (2, 1), (3, 3), (4, 4), (5, 4)",
	} {
		if _, err := conn.ExecContext(context.Background(), q); err != nil {
			r.Fatal(err)
		}
	}
}

func TestExactReferencesSharedValue(t *testing.T) {
	r := newRefsDB(t)
	r.sharedValues()
	r.exec("INSERT INTO c VALUES (1, 1)")
	r.run(Config{Table: "t", Key: "id"}, 1, 1, 3)
	r.want("SELECT id FROM t", "1", "2")
	r.want("SELECT * FROM c", "1 1")
}

const equalValues = "an index with equal values"

// raceSetups are tables in which a new child locks its parent in different ways.
var raceSetups = map[string]func(r *refsDB){
	"primary key": func(r *refsDB) {
		r.exec("CREATE TABLE t (id INT PRIMARY KEY, x INT) ENGINE=InnoDB")
		r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES t (id) ON DELETE CASCADE) ENGINE=InnoDB")
		r.exec("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	},
	// Here the child locks only this index, and not the row itself.
	"another unique index": func(r *refsDB) {
		r.exec("CREATE TABLE t (id INT PRIMARY KEY, x INT UNIQUE) ENGINE=InnoDB")
		r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES t (x) ON DELETE CASCADE) ENGINE=InnoDB")
		r.exec("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	},
	// Here the child of 5 locks only 4, which has the same value.
	equalValues: func(r *refsDB) { r.sharedValues() },
}

// TestExactReferencesRace adds a child between the read and the delete, in every
// order in which that can happen. The child must survive, or be refused.
func TestExactReferencesRace(t *testing.T) {
	const add, move = "INSERT INTO c VALUES (2, 4)", "UPDATE c SET a = 4 WHERE n = 1"
	for name, setup := range raceSetups {
		for _, tc := range []struct{ level, how string }{
			{"REPEATABLE-READ", add},
			{"READ-COMMITTED", move},
			{"SERIALIZABLE", add},
		} {
			t.Run(name+", "+tc.level+", "+tc.how[:6], func(t *testing.T) {
				ctx := context.Background()
				r := newRefsDB(t)
				setup(r)
				r.exec("INSERT INTO c VALUES (1, NULL)")
				r.exec("CREATE TABLE done (id INT PRIMARY KEY) ENGINE=InnoDB")
				r.exec("INSERT INTO done VALUES (1), (2), (3), (4), (5)")
				isolation := "transaction_isolation"
				if len(r.all("SHOW VARIABLES LIKE 'transaction_isolation'")) == 0 {
					isolation = "tx_isolation"
				}
				// The subquery in where makes a transaction read an old state of
				// the tables from then on, unless it reads with locks.
				cfg := Config{Table: "t", Key: "id", Where: "id IN (SELECT id FROM done)",
					DSN: withOptions(r.dsn, isolation+"=%27"+tc.level+"%27&innodb_lock_wait_timeout=1")}
				s := r.open(cfg)
				read := func() *core.Chunk {
					t.Helper()
					c, err := s.ReadChunk(ctx, nil, 10)
					if err != nil || c.Len() != 5 {
						t.Fatal(c, err)
					}
					return c
				}

				// The child waits while the rows are being deleted, and is then
				// refused because its parent is gone.
				keys := read().Keys
				tx, err := s.beginDelete(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if free, err := s.unreferenced(ctx, tx, keys); err != nil || !reflect.DeepEqual(free, keys) {
					t.Fatal(free, err)
				}
				if _, err := s.db.Exec(tc.how); !serverError(err, 1205) {
					t.Fatalf("a child was added to a locked row: %v", err)
				}
				if name == equalValues {
					// The child would lock only this new parent, and not wait.
					if _, err := s.db.Exec("INSERT INTO t VALUES (0, 4)"); !serverError(err, 1205) {
						t.Fatalf("a row with an equal value was added: %v", err)
					}
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}

				// The child is added first, but not committed until the delete
				// waits for it. The first attempt times out.
				chunk := read()
				other, err := r.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer other.Rollback()
				if _, err := other.Exec(tc.how); err != nil {
					t.Fatal(err)
				}
				committed := make(chan error, 1)
				go func() {
					time.Sleep(1500 * time.Millisecond)
					committed <- other.Commit()
				}()
				n, err := s.DeleteChunk(ctx, chunk)
				if err := <-committed; err != nil {
					t.Fatal(err)
				}
				want := []string{"4"}
				if name == equalValues {
					want = []string{"4", "5"}
				}
				if err != nil || n != int64(5-len(want)) {
					t.Fatalf("deleted %d rows, %v", n, err)
				}
				r.want("SELECT id FROM t ORDER BY id", want...)
				r.want("SELECT COUNT(*) FROM c WHERE a = 4", "1")

				// Nothing is left to delete in the chunk.
				if n, err := s.DeleteChunk(ctx, chunk); err != nil || n != 0 {
					t.Fatalf("deleted %d rows, %v", n, err)
				}
			})
		}
	}
}

// TestExactReferencesOldSnapshot checks that the reads before a delete see the
// newest rows, even in a transaction that shows older ones to other reads.
func TestExactReferencesOldSnapshot(t *testing.T) {
	ctx := context.Background()
	r := newRefsDB(t)
	raceSetups["another unique index"](r)
	s := r.open(Config{Table: "t", Key: "id"})
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	count := func() (n int) {
		t.Helper()
		if err := tx.QueryRow("SELECT COUNT(*) FROM c").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	count()
	r.exec("INSERT INTO c VALUES (1, 2)")
	if n := count(); n != 0 {
		t.Fatalf("the transaction sees %d rows, so this test shows nothing", n)
	}
	free, err := s.unreferenced(ctx, tx, []any{int64(1), int64(2), int64(3)})
	if err != nil || !reflect.DeepEqual(free, []any{int64(1), int64(3)}) {
		t.Fatalf("got %v, %v", free, err)
	}
}

// TestExactReferencesDeadlock makes the server roll back a delete that holds
// locks. All of it must be done again, because rows can have gained children.
func TestExactReferencesDeadlock(t *testing.T) {
	r := newRefsDB(t)
	raceSetups["primary key"](r)
	r.exec("CREATE TABLE heavy (n INT PRIMARY KEY) ENGINE=InnoDB")
	s := r.open(Config{Table: "t", Key: "id"})
	c, err := s.ReadChunk(context.Background(), nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := r.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	// The server rolls back the transaction that has changed less.
	for _, q := range []string{"INSERT INTO heavy VALUES " + values(1, 500, "?"), "INSERT INTO c VALUES (1, 5)"} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	type result struct {
		n   int64
		err error
	}
	deleted := make(chan result, 1)
	go func() {
		n, err := s.DeleteChunk(context.Background(), c)
		deleted <- result{n, err}
	}()
	time.Sleep(500 * time.Millisecond) // now the delete has locked 1 to 4 and waits for 5
	if _, err := tx.Exec("INSERT INTO c VALUES (2, 2)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := <-deleted; got.err != nil || got.n != 3 {
		t.Fatalf("deleted %d rows, %v", got.n, got.err)
	}
	r.want("SELECT id FROM t", "2", "5")
	r.want("SELECT * FROM c ORDER BY n", "1 5", "2 2")
}

// TestExactReferencesRefused lists what a job cannot start with, because rows
// that others refer to could be lost.
func TestExactReferencesRefused(t *testing.T) {
	r := newRefsDB(t)
	r.exec("CREATE TABLE t (id INT PRIMARY KEY, x INT UNIQUE) ENGINE=InnoDB")
	r.exec("CREATE TABLE free (id INT PRIMARY KEY) ENGINE=InnoDB")
	r.exec("CREATE VIEW v AS SELECT * FROM t")
	child := quote(otherRefs) + ".`c`"
	r.exec("CREATE TABLE " + child + " (n INT PRIMARY KEY, a INT, note INT, FOREIGN KEY (a) REFERENCES " + quote(refsName) + ".t (x) ON DELETE CASCADE) ENGINE=InnoDB")
	r.exec("CREATE TABLE sizes (id INT PRIMARY KEY, size ENUM('s','l') UNIQUE) ENGINE=InnoDB")
	r.exec("CREATE TABLE prices (id INT PRIMARY KEY, price DECIMAL(4,2) UNIQUE) ENGINE=InnoDB")
	r.exec("CREATE TABLE offers (n INT PRIMARY KEY, price DECIMAL(4,0), FOREIGN KEY (price) REFERENCES prices (price) ON DELETE CASCADE) ENGINE=InnoDB")
	// The server takes 5 for a reference to 0.05.
	r.exec("INSERT INTO prices VALUES (1, 0.05)")
	r.exec("INSERT INTO offers VALUES (1, 5)")
	r.exec("CREATE TABLE shirts (n INT PRIMARY KEY, size ENUM('l','s'), FOREIGN KEY (size) REFERENCES sizes (size)) ENGINE=InnoDB")

	user := r.limitedUser()
	r.exec("GRANT SELECT, DELETE ON " + quote(refsName) + ".* TO tp_test_refs")

	const process, onColumn, onChild = "GRANT PROCESS ON *.* TO tp_test_refs", "GRANT SELECT (n, note) ON %s TO tp_test_refs", "GRANT SELECT ON %s TO tp_test_refs"
	for _, tc := range []struct {
		name, grant, table, options string
		limited                     bool // connect as the user above
		refused                     string
	}{
		{"no PROCESS", "", "t", "", true, "GRANT PROCESS ON *.*"},
		{"no PROCESS, no foreign keys", "", "free", "", true, "GRANT PROCESS ON *.*"},
		{"no rights to the child", process, "t", "", true, "GRANT SELECT ON " + child},
		{"PROCESS, no foreign keys", "", "free", "", true, ""},
		{"no right to the column", fmt.Sprintf(onColumn, child), "t", "", true, "GRANT SELECT ON " + child},
		{"all rights", fmt.Sprintf(onChild, child), "t", "", true, ""},
		{"checks off", "", "t", "foreign_key_checks=0", false, "foreign_key_checks"},
		{"chained transactions", "", "t", "completion_type=1", false, "completion_type"},
		{"limited lists", "", "t", "sql_select_limit=100", false, "sql_select_limit"},
		{"view", "", "v", "", false, "is a view"},
		{"no such table", "", "nope", "", false, "nope"},
		{"other ENUM", "", "sizes", "", false, "must have the same type"},
		{"other DECIMAL", "", "prices", "", false, "must have the same type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.grant != "" {
				r.exec(tc.grant)
			}
			dsn := r.dsn
			if tc.limited {
				dsn = user
			}
			cfg := Config{DSN: withOptions(dsn, tc.options), Table: tc.table, Key: "id", Deletes: true, Logger: quiet}
			s, err := Open(context.Background(), cfg)
			if err == nil {
				s.Close()
			}
			if tc.refused == "" && err != nil || tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)) {
				t.Errorf("got error %v, want one about %q", err, tc.refused)
			}
			// A copy deletes nothing, and the setting turns the checks off.
			for _, off := range []Config{{Deletes: false}, {Deletes: true, IgnoreForeignKeys: true}} {
				cfg.Deletes, cfg.IgnoreForeignKeys = off.Deletes, off.IgnoreForeignKeys
				if s, err := Open(context.Background(), cfg); err == nil {
					s.Close()
				} else if tc.table != "nope" {
					t.Errorf("%+v: %v", off, err)
				}
			}
		})
	}
}

// TestExactReferencesUnseen has a child that the user cannot see, and that has a
// letter in its name that decodeName does not know.
func TestExactReferencesUnseen(t *testing.T) {
	r := newRefsDB(t)
	r.exec("CREATE TABLE `té` (id INT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	r.exec("CREATE TABLE `cé` (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES `té` (id) ON DELETE CASCADE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	user := r.limitedUser()
	r.exec("GRANT PROCESS ON *.* TO tp_test_refs")
	r.exec("GRANT SELECT, DELETE ON `té` TO tp_test_refs")
	cfg := Config{DSN: user, Table: "té", Key: "id", Deletes: true, Logger: quiet}
	if s, err := Open(context.Background(), cfg); err == nil {
		s.Close()
		t.Fatal("the job may start")
	} else {
		t.Log(err)
	}
	r.exec("GRANT SELECT ON `cé` TO tp_test_refs")
	if s := r.open(cfg); len(s.references) != 1 || s.references[0].table != "cé" {
		t.Fatalf("found %v", s.references)
	}
}

// TestExactReferencesUnseenSimilar has a child that the user cannot see, and one
// that it can see. Where the server does not list names exactly, the second could
// be taken for the first.
func TestExactReferencesUnseenSimilar(t *testing.T) {
	for _, tc := range []struct{ hidden, visible string }{
		{"kß", "k中"},
		{"kß", "kä"},
		{"ßß", "ß中"},
		{"ß中", "ßß"},
	} {
		t.Run(tc.hidden+" behind "+tc.visible, func(t *testing.T) {
			r := newRefsDB(t)
			r.exec("CREATE TABLE t (id INT PRIMARY KEY) ENGINE=InnoDB")
			user := r.limitedUser()
			r.exec("GRANT PROCESS ON *.* TO tp_test_refs")
			r.exec("GRANT SELECT, DELETE ON t TO tp_test_refs")
			for _, name := range []string{tc.hidden, tc.visible} {
				r.exec("CREATE TABLE " + quote(name) + " (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES t (id) ON DELETE CASCADE) ENGINE=InnoDB")
			}
			r.exec("GRANT SELECT ON " + quote(tc.visible) + " TO tp_test_refs")
			cfg := Config{DSN: user, Table: "t", Key: "id", Deletes: true, Logger: quiet}
			if s, err := Open(context.Background(), cfg); err == nil {
				s.Close()
				t.Fatalf("the job may start with %v", s.references)
			} else if !strings.Contains(err.Error(), "GRANT SELECT ON") {
				t.Fatal(err)
			}
			r.exec("GRANT SELECT ON " + quote(tc.hidden) + " TO tp_test_refs")
			if s := r.open(cfg); len(s.references) != 2 || s.references[0].table == s.references[1].table {
				t.Fatalf("found %v", s.references)
			}
		})
	}
}

// TestExactReferencesUnseenColumn has a user who may not read the column that a
// foreign key refers to. The error must not blame the type of the column.
func TestExactReferencesUnseenColumn(t *testing.T) {
	r := newRefsDB(t)
	r.exec("CREATE TABLE t (id INT PRIMARY KEY, x INT UNIQUE, note INT) ENGINE=InnoDB")
	r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES t (x) ON DELETE CASCADE) ENGINE=InnoDB")
	r.exec("INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)")
	r.exec("INSERT INTO c VALUES (1, 2)")
	user := r.limitedUser()
	r.exec("GRANT PROCESS ON *.* TO tp_test_refs")
	r.exec("GRANT SELECT ON c TO tp_test_refs")
	r.exec("GRANT SELECT (id), DELETE ON t TO tp_test_refs")
	cfg := Config{DSN: user, Table: "t", Key: "id", Purge: true, KeysOnly: true, Deletes: true, Logger: quiet}
	s, err := Open(context.Background(), cfg)
	if err == nil {
		s.Close()
	}
	if want := `cannot read the column "x"`; err == nil || !strings.Contains(err.Error(), want) ||
		!strings.Contains(err.Error(), "GRANT SELECT ON "+quote(refsName)+".`t`") {
		t.Fatalf("got error %v, want one that has %s", err, want)
	}
	r.exec("GRANT SELECT (x) ON t TO tp_test_refs")
	r.run(cfg, 1, 1, 1)
	r.want("SELECT id FROM t", "2")
}

// TestExactReferencesOtherCase has foreign keys to two tables whose names are equal
// for information_schema. Only those to the source table count.
func TestExactReferencesOtherCase(t *testing.T) {
	r := newRefsDB(t)
	if fold := r.all("SELECT @@lower_case_table_names"); fold[0] != "0" {
		t.Skip("the server ignores the case of table names")
	}
	for _, name := range []string{"Parent", "pärent"} {
		t.Run(name, func(t *testing.T) {
			r := &refsDB{T: t, DB: r.DB, dsn: r.dsn}
			r.exec("DROP TABLE IF EXISTS c, C, parent, " + quote(name))
			r.exec("CREATE TABLE parent (id INT PRIMARY KEY, x BIGINT UNIQUE) ENGINE=InnoDB")
			r.exec("CREATE TABLE " + quote(name) + " (id INT PRIMARY KEY, x INT UNIQUE, code INT UNIQUE) ENGINE=InnoDB")
			r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, b INT, d BIGINT, FOREIGN KEY (a) REFERENCES parent (id) ON DELETE CASCADE," +
				" FOREIGN KEY (b) REFERENCES " + quote(name) + " (code) ON DELETE CASCADE, FOREIGN KEY (d) REFERENCES parent (x) ON DELETE CASCADE) ENGINE=InnoDB")
			r.exec("CREATE TABLE C (n INT PRIMARY KEY, a INT, CONSTRAINT other_case FOREIGN KEY (a) REFERENCES " + quote(name) + " (id) ON DELETE CASCADE) ENGINE=InnoDB")
			r.exec("INSERT INTO parent VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
			r.exec("INSERT INTO " + quote(name) + " VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
			r.exec("INSERT INTO c VALUES (1, 1, 200, 40)")
			r.exec("INSERT INTO C VALUES (1, 3)")
			r.run(Config{Table: "parent", Key: "id"}, 1, 1, 2)
			r.want("SELECT id FROM parent ORDER BY id", "1", "4")
			r.run(Config{Table: name, Key: "id"}, 1, 1, 1)
			r.want("SELECT id FROM "+quote(name)+" ORDER BY id", "2", "3")
			r.want("SELECT * FROM c", "1 1 200 40")
			r.want("SELECT * FROM C", "1 3")
		})
	}
}

// TestExactReferencesSpaces has a VARCHAR value with a space at the end. For the
// server, a CHAR without it refers to it. A query finds that only with collations
// that ignore such spaces, so the job may not start with others.
func TestExactReferencesSpaces(t *testing.T) {
	r := newRefsDB(t)
	for collation, ignores := range map[string]bool{"utf8mb4_bin": true, "utf8mb4_0900_ai_ci": false, "utf8mb4_nopad_bin": false} {
		t.Run(collation, func(t *testing.T) {
			r := &refsDB{T: t, DB: r.DB, dsn: r.dsn}
			if _, err := r.Exec("DO _utf8mb4'a' COLLATE " + collation); err != nil {
				t.Skip(err)
			}
			r.exec("DROP TABLE IF EXISTS c, t")
			r.exec("CREATE TABLE t (id INT PRIMARY KEY, x VARCHAR(5) UNIQUE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE " + collation)
			r.exec("CREATE TABLE c (n INT PRIMARY KEY, a CHAR(9), FOREIGN KEY (a) REFERENCES t (x) ON DELETE CASCADE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE " + collation)
			r.exec("INSERT INTO t VALUES (1, 'ab ')")
			r.exec("INSERT INTO c VALUES (1, 'ab')")
			cfg := Config{DSN: r.dsn, Table: "t", Key: "id", Deletes: true, Logger: quiet}
			if ignores {
				r.run(cfg, 1, 1, 0)
				return
			}
			s, err := Open(context.Background(), cfg)
			if err == nil {
				s.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "must have the same type") {
				t.Fatalf("got error %v", err)
			}
		})
	}
}

// TestExactReferencesSimilarName has a foreign key to a table whose name differs
// in one letter that decodeName does not know. If the job starts, it must not
// take the foreign key for one to its own table.
func TestExactReferencesSimilarName(t *testing.T) {
	r := newRefsDB(t)
	r.exec("CREATE TABLE `té` (id INT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	r.exec("CREATE TABLE `tö` (id INT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES `tö` (id)) ENGINE=InnoDB")
	s, err := Open(context.Background(), Config{DSN: r.dsn, Table: "té", Key: "id", Deletes: true, Logger: quiet})
	if err != nil {
		if !strings.Contains(err.Error(), "only in letters outside A to Z") {
			t.Fatal(err)
		}
		return
	}
	defer s.Close()
	if len(s.references) != 0 {
		t.Fatalf("found %v", s.references)
	}
}

// TestExactReferencesNoGapLocks needs MySQL 5.7 that was started with
// --innodb-locks-unsafe-for-binlog, which cannot be set later. A row with an equal
// value can be added there while the others are locked.
func TestExactReferencesNoGapLocks(t *testing.T) {
	r := newRefsDB(t)
	if v := r.all("SHOW VARIABLES LIKE 'innodb_locks_unsafe_for_binlog'"); len(v) == 0 || !strings.HasSuffix(v[0], " ON") {
		t.Skip("the server always has gap locks")
	}
	r.sharedValues()
	r.exec("CREATE TABLE plain (id INT PRIMARY KEY) ENGINE=InnoDB")
	r.exec("CREATE TABLE plain_child (n INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES plain (id)) ENGINE=InnoDB")
	r.open(Config{Table: "plain", Key: "id"}) // its values are unique
	s, err := Open(context.Background(), Config{DSN: r.dsn, Table: "t", Key: "id", Deletes: true, Logger: quiet})
	if err == nil {
		s.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "innodb_locks_unsafe_for_binlog") {
		t.Fatalf("got error %v", err)
	}
}

// TestExactReferencesHiddenIndex hides the index that a foreign key uses, so
// that no query can lock rows in it.
func TestExactReferencesHiddenIndex(t *testing.T) {
	r := newRefsDB(t)
	raceSetups["another unique index"](r)
	if _, err := r.Exec("ALTER TABLE t ALTER INDEX x INVISIBLE"); err != nil {
		if _, err := r.Exec("ALTER TABLE t ALTER INDEX x IGNORED"); err != nil {
			t.Skip("the server cannot hide this index")
		}
	}
	s, err := Open(context.Background(), Config{DSN: r.dsn, Table: "t", Key: "id", Deletes: true, Logger: quiet})
	if err == nil {
		s.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "make the index visible") {
		t.Fatalf("got error %v", err)
	}
}

// TestExactReferencesIgnored checks that the setting brings back the behaviour
// of the server.
func TestExactReferencesIgnored(t *testing.T) {
	r := newRefsDB(t)
	raceSetups["primary key"](r)
	r.exec("INSERT INTO c VALUES (1, 1)")
	r.run(Config{Table: "t", Key: "id", IgnoreForeignKeys: true}, 1, 1, 5)
	r.want("SELECT * FROM c")
}

// TestExactReferencesNone checks that a table that nothing refers to is read and
// deleted with the same statements as if foreign keys were ignored.
func TestExactReferencesNone(t *testing.T) {
	ctx := context.Background()
	r := newRefsDB(t)
	r.exec("CREATE TABLE p (id INT PRIMARY KEY) ENGINE=InnoDB")
	r.exec("CREATE TABLE t (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES p (id) ON DELETE CASCADE) ENGINE=InnoDB")
	r.exec("INSERT INTO p VALUES (1)")
	r.exec("INSERT INTO t VALUES (1, 1), (2, 1)")
	for _, ignore := range []bool{true, false} {
		s := r.open(Config{Table: "t", Key: "id", Where: "a = 1", IgnoreForeignKeys: ignore})
		q, _, err := s.selectQuery(int64(0), nil, 1)
		if want := "SELECT * FROM `t` WHERE (a = 1) AND `id` > ? ORDER BY `id` LIMIT ?"; err != nil || q != want {
			t.Errorf("reads with %s, %v", q, err)
		}
		c, err := s.ReadChunk(ctx, nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		s.db.SetMaxOpenConns(1) // the counters are those of one connection
		before := statements(t, s.db)
		if n, err := s.DeleteChunk(ctx, c); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		after := statements(t, s.db)
		if after["Com_stmt_execute"]-before["Com_stmt_execute"] != 1 || after["Com_delete"]-before["Com_delete"] != 1 || after["Com_begin"] != before["Com_begin"] {
			t.Errorf("ignore %v: a delete changed the counters from %v to %v", ignore, before, after)
		}
	}
}

// statements returns the counters of one session whose names start with Com_ or
// that show how rows were read.
func statements(t *testing.T, db *sql.DB) map[string]int {
	t.Helper()
	rows, err := db.Query("SHOW SESSION STATUS WHERE Variable_name LIKE 'Com\\_%' OR Variable_name LIKE 'Handler\\_read%' OR Variable_name = 'Sort_rows'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	counters := map[string]int{}
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err != nil {
			t.Fatal(err)
		}
		counters[name] = n
	}
	return counters
}

// TestExactReferencesUseIndexes checks that a chunk costs a look into the child
// table for each row, and neither a read of that whole table nor a sort.
func TestExactReferencesUseIndexes(t *testing.T) {
	ctx := context.Background()
	r := newRefsDB(t)
	r.exec("CREATE TABLE t (id INT PRIMARY KEY, at DATETIME NOT NULL, x INT UNIQUE, note CHAR(100), KEY (at)) ENGINE=InnoDB")
	r.exec("CREATE TABLE c (n INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a) REFERENCES t (id), FOREIGN KEY (b) REFERENCES t (x)) ENGINE=InnoDB")
	r.exec("INSERT INTO t VALUES " + values(1, 20000, "?, '2024-01-01' + INTERVAL ? SECOND, ?, ?"))
	r.exec("INSERT INTO c SELECT id, IF(id % 3 = 0, id, NULL), IF(id % 3 = 1, id, NULL) FROM t")
	r.exec("ANALYZE TABLE t, c")
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"key walk", Config{}},
		{"window", Config{ScanWindow: 5000}},
		{"order_by", Config{OrderBy: "at"}},
		{"order_by, keys only", Config{OrderBy: "at", KeysOnly: true, Purge: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Table, cfg.Key, cfg.Where = "t", "id", "at < '2025-01-01'"
			s := r.open(cfg)
			s.db.SetMaxOpenConns(1)
			cost := func(what string, most int, f func()) {
				t.Helper()
				before := statements(t, s.db)
				f()
				after := statements(t, s.db)
				reads := 0
				for name := range after {
					if strings.HasPrefix(name, "Handler_read") {
						reads += after[name] - before[name]
					}
				}
				if reads > most || after["Sort_rows"] != before["Sort_rows"] {
					t.Errorf("%s read %d index entries and sorted %d rows", what, reads, after["Sort_rows"]-before["Sort_rows"])
				}
			}
			var cursor any = int64(9000)
			if cfg.OrderBy != "" {
				cursor = []any{"2024-01-01 02:30:00", int64(9000)}
			}
			q, args, err := s.selectQuery(cursor, nil, 100)
			if err != nil {
				t.Fatal(err)
			}
			var c *core.Chunk
			cost("a chunk", 1500, func() {
				if c, err = s.query(ctx, q, args); err != nil || c.Len() != 100 {
					t.Fatal(c, err)
				}
			})
			idx, err := position(c, "id")
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range c.Rows {
				c.Keys = append(c.Keys, row[idx])
			}
			cost("locking", 2500, func() {
				tx, err := s.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if free, err := s.unreferenced(ctx, tx, c.Keys); err != nil || len(free) != 100 {
					t.Fatal(free, err)
				}
			})
		})
	}
}

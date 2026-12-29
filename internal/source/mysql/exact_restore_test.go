package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

var encoders = []core.Encoder{format.Parquet{}, format.JSONL{}, format.JSONL{Gzip: true}}

// restoreTest has the table tp_test_exact, an archive of it, and a single
// connection without strict mode, so that any value can be stored.
type restoreTest struct {
	*testing.T
	db   *sql.DB
	dsn  string
	exec func(string, ...any)
	sink core.Sink
	enc  core.Encoder
}

func newRestoreTest(t *testing.T, columns string) *restoreTest {
	t.Helper()
	db, dsn, exec := exactTable(t, "x INT")
	db.SetMaxOpenConns(1)
	exec("SET sql_mode = 'NO_AUTO_VALUE_ON_ZERO,ALLOW_INVALID_DATES'")
	exec("DROP TABLE tp_test_exact")
	exec("CREATE TABLE tp_test_exact (" + columns + ")")
	sink, err := local.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return &restoreTest{t, db, dsn, exec, sink, format.JSONL{}}
}

// archive runs a job that moves all rows to the archive.
func (rt *restoreTest) archive() core.State {
	rt.Helper()
	s, err := Open(context.Background(), Config{DSN: rt.dsn, Table: "tp_test_exact", Key: "id"})
	if err != nil {
		rt.Fatal(err)
	}
	defer s.Close()
	r := &core.Runner{Source: s, Sink: rt.sink, Encoder: rt.enc,
		Options: core.Options{Job: "job", Mode: core.ModeArchive, ChunkSize: 4, Logger: slog.New(slog.DiscardHandler)}}
	st, err := r.Run(context.Background())
	if err != nil {
		rt.Fatal(err)
	}
	if n := rt.count("tp_test_exact"); n != 0 {
		rt.Fatalf("%d rows are left after archiving", n)
	}
	return st
}

func (rt *restoreTest) restoreWith(dsn, table string, dryRun bool) (core.RestoreResult, error) {
	target, err := OpenTarget(context.Background(), TargetConfig{DSN: dsn, Table: table, Key: "id", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		return core.RestoreResult{}, err
	}
	defer target.Close()
	r := &core.Restorer{Sink: rt.sink, Target: target,
		Decoders: []core.Decoder{format.Parquet{}, format.JSONL{}, format.JSONL{Gzip: true}},
		Options:  core.RestoreOptions{Job: "job", Range: core.All, DryRun: dryRun, Logger: slog.New(slog.DiscardHandler)}}
	return r.Run(context.Background())
}

func (rt *restoreTest) restore() (core.RestoreResult, error) {
	return rt.restoreWith(rt.dsn, "tp_test_exact", false)
}

// fails checks that a restore stops with an error that has this text, and that
// the table has as many rows as before.
func (rt *restoreTest) fails(want string) {
	rt.Helper()
	before := rt.count("tp_test_exact")
	_, err := rt.restore()
	if err == nil || !strings.Contains(err.Error(), want) {
		rt.Errorf("got the error %v, want one with %q", err, want)
	}
	if after := rt.count("tp_test_exact"); after != before {
		rt.Errorf("the table had %d rows and has %d after the failed restore", before, after)
	}
}

func (rt *restoreTest) count(table string) (n int) {
	rt.Helper()
	if err := rt.db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		rt.Fatal(err)
	}
	return n
}

// keep copies the table, so that the server itself can compare it later.
func (rt *restoreTest) keep() {
	rt.exec("DROP TABLE IF EXISTS tp_test_kept")
	rt.exec("CREATE TABLE tp_test_kept LIKE tp_test_exact")
	rt.Cleanup(func() { rt.db.Exec("DROP TABLE tp_test_kept") })
	rt.exec("INSERT INTO tp_test_kept (" + rt.columns(false) + ") SELECT " + rt.columns(false) + " FROM tp_test_exact")
}

// columns lists the columns that are not generated, or all.
func (rt *restoreTest) columns(all bool) string {
	rt.Helper()
	s := &Source{cfg: Config{Table: "tp_test_exact", Key: "id"}, db: rt.db}
	cols, err := s.describe(context.Background())
	if err != nil {
		rt.Fatal(err)
	}
	var names []string
	for _, c := range cols {
		if all || !c.generated {
			names = append(names, quote(c.name))
		}
	}
	return strings.Join(names, ", ")
}

// matchesKept compares all columns with the copy that keep made. The bytes are
// compared too, because the server takes texts such as 'a' and 'A' for equal.
func (rt *restoreTest) matchesKept(table string) {
	rt.Helper()
	if n, want := rt.count(table), rt.count("tp_test_kept"); n != want {
		rt.Errorf("%s has %d rows, want %d", table, n, want)
	}
	for _, col := range strings.Split(rt.columns(true), ", ") {
		var differ int
		q := fmt.Sprintf(`SELECT COUNT(*) FROM tp_test_kept k JOIN %s r ON k.id = r.id
			WHERE NOT (k.%[2]s <=> r.%[2]s) OR NOT (HEX(k.%[2]s) <=> HEX(r.%[2]s))`, table, col)
		if err := rt.db.QueryRow(q).Scan(&differ); err != nil {
			rt.Fatal(err)
		}
		if differ > 0 {
			rt.Errorf("column %s differs in %d rows of %s", col, differ, table)
		}
	}
}

// typeColumns has a column of every type that all servers know, and typeRows
// the values that are the easiest to get wrong. The first row is all NULL.
var typeColumns = []struct{ name, typ string }{
	{"ti", "TINYINT"}, {"tu", "TINYINT UNSIGNED"}, {"flag", "TINYINT(1)"}, {"si", "SMALLINT"}, {"mi", "MEDIUMINT"},
	{"iz", "INT UNSIGNED ZEROFILL"}, {"bi", "BIGINT"}, {"bu", "BIGINT UNSIGNED"},
	{"de", "DECIMAL(65,30)"}, {"dz", "DECIMAL(10,2) ZEROFILL"},
	{"fl", "FLOAT"}, {"fm", "FLOAT(7,3)"}, {"fu", "FLOAT UNSIGNED"}, {"dbl", "DOUBLE"}, {"dm", "DOUBLE(20,5)"},
	{"bit64", "BIT(64)"}, {"bit1", "BIT(1)"}, {"ye", "YEAR"},
	{"da", "DATE"}, {"dt", "DATETIME"}, {"dt6", "DATETIME(6)"}, {"ts", "TIMESTAMP NULL"}, {"ts6", "TIMESTAMP(6) NULL"},
	{"tm", "TIME"}, {"tm6", "TIME(6)"},
	{"ch", "CHAR(10)"}, {"cg", "CHAR(10) CHARACTER SET gbk"}, {"vc", "VARCHAR(50) CHARACTER SET utf8mb4"},
	{"vl", "VARCHAR(50) CHARACTER SET latin1"}, {"vu", "VARCHAR(50) CHARACTER SET ucs2"},
	{"tt", "TINYTEXT"}, {"tx", "TEXT CHARACTER SET utf8mb4"}, {"mt", "MEDIUMTEXT"}, {"lt", "LONGTEXT"},
	{"bn", "BINARY(8)"}, {"vb", "VARBINARY(50)"}, {"tb", "TINYBLOB"}, {"bl", "BLOB"}, {"mb", "MEDIUMBLOB"}, {"lb", "LONGBLOB"},
	{"en", "ENUM('a','it''s','?')"}, {"em", "ENUM('b','')"}, {"se", "SET('p','q','r')"},
	{"js", "JSON"}, {"ge", "GEOMETRY"}, {"po", "POINT"},
}

var typeRows = []string{
	strings.TrimSuffix(strings.Repeat("NULL,", 46), ","),
	`-128,255,2,-32768,-8388608,7,-9223372036854775808,18446744073709551615,
	-99999999999999999999999999999999999.999999999999999999999999999999,1.10,
	0.1,1234.567,16777217,0.1,123456789012345.12345,
	b'1111111111111111111111111111111111111111111111111111111111111111',b'1',1901,
	'0000-00-00','0000-00-00','0000-00-00 00:00:00.000001','0000-00-00','0000-00-00','-838:59:59','-838:59:59.000000',
	'a  ','订单','Ünï 😀  ','é €','注文','x','line\nbreak\\ "quoted" \0 end','m','l',
	X'0100',X'00FF20',X'',X'00FF27225C0A',X'FF',X'00',
	'it''s','','p,r','{"b": [1, 2.5, null, true, "é"], "a": 18446744073709551615, "e": 1e200, "f": 0.1}',
	ST_GeomFromText('LINESTRING(0 0, 1.5 -2.25)', 4326),ST_GeomFromText('POINT(1 2)')`,
	`127,0,-1,32767,8388607,4294967295,9223372036854775807,9223372036854775808,
	0.000000000000000000000000000001,99999999.99,
	-3.4028234e38,-9999.999,1.17549e-38,-1.7976931348623157e308,-0.00001,
	b'0',b'0',2155,
	'2024-02-31','2024-00-10 23:59:59','9999-12-31 23:59:59.999999','1970-01-01 00:00:01','2038-01-19 03:14:07.999999','838:59:59','00:00:00.000001',
	'','','','','','','','','',
	'','','','','','',
	'','b','','[]',ST_GeomFromText('POLYGON((0 0,0 1,1 1,0 0))'),ST_GeomFromText('POINT(-1e300 1e-300)')`,
	`0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,b'1010',b'0',0,
	'2024-02-29','2024-02-29 12:00:00','2024-02-29 12:00:00.5','2024-03-31 01:30:00','2024-10-27 01:30:00.123456','00:00:00','-00:00:00.5',
	'?','?','NULL','?','?','0','?','?','?',
	'a','a ','?','?','?','?',
	'zz','b','q','"text"',ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1))'),ST_GeomFromText('POINT(0 0)')`,
	`1,1,1,1,1,1,1,1,1,1,3.1415927,0.001,8388609.5,2.2250738585072014e-308,1.5,b'1',b'1',2000,
	'1000-01-01','1000-01-01','1000-01-01','2001-01-01','2001-01-01','12:34:56','12:34:56.789',
	' x','x','x','x','x','x','x',REPEAT('x',200000),REPEAT('é',100000),
	'x','x','x','x','x',REPEAT(X'00FF',500000),
	'a','b','p','{"price": 12.5}',ST_GeomFromText('POINT(1 1)'),ST_GeomFromText('POINT(1 1)')`,
}

// TestExactRestoreTypes archives and restores all types, in every format, into
// the same table and into another one. The server compares the result with the
// rows as they were.
func TestExactRestoreTypes(t *testing.T) {
	for _, enc := range encoders {
		t.Run(enc.Ext(), func(t *testing.T) {
			columns := "id INT AUTO_INCREMENT PRIMARY KEY"
			for _, c := range typeColumns {
				columns += ", " + c.name + " " + c.typ
			}
			rt := newRestoreTest(t, columns+", ve INT AS (late * 2) VIRTUAL, vs VARCHAR(60) CHARACTER SET utf8mb4 AS (CONCAT(vc, '!')) STORED, late INT")
			rt.enc = enc
			for i, row := range typeRows {
				rt.exec(fmt.Sprintf("INSERT INTO tp_test_exact (id, %s, late) VALUES (%d, %s, %d)", names(), i-1, row, i))
			}
			rt.keep()
			rt.archive()
			rt.exec("DROP TABLE IF EXISTS tp_test_other")
			rt.exec("CREATE TABLE tp_test_other LIKE tp_test_exact")
			t.Cleanup(func() { rt.db.Exec("DROP TABLE tp_test_other") })

			for _, table := range []string{"tp_test_exact", "tp_test_other"} {
				res, err := rt.restoreWith(rt.dsn, table, true)
				if err != nil || res.Inserted != 5 || rt.count(table) != 0 {
					t.Fatalf("dry run: %+v, %v, %d rows in the table", res, err, rt.count(table))
				}
				if res, err = rt.restoreWith(rt.dsn, table, false); err != nil || res.Inserted != 5 || res.Rows != 5 {
					t.Fatalf("%+v, %v", res, err)
				}
				rt.matchesKept(table)
				if res, err = rt.restoreWith(rt.dsn, table, false); err != nil || res.Inserted != 0 || res.Existing != 5 {
					t.Fatalf("second time: %+v, %v", res, err)
				}
			}
			var bad int
			if err := rt.db.QueryRow("SELECT en+0 FROM tp_test_exact WHERE id = 2").Scan(&bad); err != nil || bad != 0 {
				t.Errorf("the invalid ENUM value came back as member %d, %v", bad, err)
			}
		})
	}
}

func names() string {
	var out []string
	for _, c := range typeColumns {
		out = append(out, c.name)
	}
	return strings.Join(out, ", ")
}

// supports skips a test on servers that reject a statement.
func (rt *restoreTest) supports(q string) {
	rt.Helper()
	if _, err := rt.db.Exec(q); err != nil {
		rt.Skipf("not on this server: %v", err)
	}
}

// TestExactRestoreSpecial has types and columns that only some servers know.
func TestExactRestoreSpecial(t *testing.T) {
	for _, tc := range []struct{ name, columns, options, insert string }{
		{"uuid", "id INT PRIMARY KEY, v UUID", "",
			"VALUES (1, '123e4567-e89b-12d3-a456-426655440000'), (2, NULL), (3, '00000000-0000-0000-0000-000000000000')"},
		{"inet4", "id INT PRIMARY KEY, v INET4", "", "VALUES (1, '10.0.0.1'), (2, NULL), (3, '0.0.0.0')"},
		{"inet6", "id INT PRIMARY KEY, v INET6", "", "VALUES (1, '2001:db8::ff00:42:8329'), (2, '::'), (3, '::ffff:1.2.3.4')"},
		{"vector", "id INT PRIMARY KEY, v VECTOR(3) NOT NULL", "", "VALUES (1, VEC_FromText('[1.5,-2,0.1]'))"},
		{"json null", "id INT PRIMARY KEY, v JSON", "", "VALUES (1, 'null'), (2, NULL), (3, '\"\"')"},
		{"invisible", "id INT PRIMARY KEY, v INT, h VARCHAR(9) DEFAULT 'x' INVISIBLE", "", "(id, v, h) VALUES (1, 1, 'secret'), (2, 2, NULL)"},
		{"on update", "id INT PRIMARY KEY, v TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP", "",
			"VALUES (1, '2001-01-01'), (2, NULL)"},
		{"system versioned", "id INT PRIMARY KEY, v INT", "WITH SYSTEM VERSIONING", "VALUES (1, 1), (2, 2)"},
		{"partitions", "id INT NOT NULL AUTO_INCREMENT, d DATE NOT NULL, PRIMARY KEY (id, d)", "PARTITION BY HASH (id) PARTITIONS 3",
			"VALUES (1, 20200101), (2, 20200102)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newRestoreTest(t, "id INT")
			rt.exec("DROP TABLE tp_test_exact")
			rt.supports("CREATE TABLE tp_test_exact (" + tc.columns + ") " + tc.options)
			rt.exec("INSERT INTO tp_test_exact " + tc.insert)
			rt.keep()
			rt.archive()
			if res, err := rt.restore(); err != nil || res.Inserted != res.Rows {
				t.Fatalf("%+v, %v", res, err)
			}
			rt.matchesKept("tp_test_exact")
		})
	}
}

// TestExactRestoreFloats restores random numbers of every size. The server
// compares FLOAT values as they are stored, not as text.
func TestExactRestoreFloats(t *testing.T) {
	for _, enc := range encoders[:2] {
		rt := newRestoreTest(t, "id INT PRIMARY KEY, f FLOAT, d DOUBLE")
		rt.enc = enc
		r := rand.New(rand.NewPCG(1, 2))
		var values []string
		for i := 0; len(values) < 3000; i++ {
			f, d := math.Float32frombits(r.Uint32()), math.Float64frombits(r.Uint64())
			if f-f != 0 || d-d != 0 {
				continue // infinite or not a number, which the server does not store
			}
			values = append(values, fmt.Sprintf("(%d, %v, %v)", i, float64(f), d))
		}
		rt.exec("INSERT INTO tp_test_exact VALUES " + strings.Join(values, ","))
		rt.keep()
		rt.archive()
		if res, err := rt.restore(); err != nil || res.Inserted != 3000 {
			t.Fatalf("%+v, %v", res, err)
		}
		rt.matchesKept("tp_test_exact")
	}
}

// TestExactRestoreJSONDecimal has a DECIMAL inside JSON, which the text in the
// archive does not show.
func TestExactRestoreJSONDecimal(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v JSON")
	rt.exec("INSERT INTO tp_test_exact VALUES (1, JSON_OBJECT('price', CAST(1.10 AS DECIMAL(10,2))))")
	rt.archive()
	if res, err := rt.restore(); err != nil || res.Inserted != 1 {
		t.Fatalf("%+v, %v", res, err)
	}
	rt.exec("DELETE FROM tp_test_exact")
	rt.exec("INSERT INTO tp_test_exact VALUES (2, JSON_OBJECT('price', CAST('12345678901234567890.12' AS DECIMAL(30,2))))")
	rt.archive()
	var isJSON bool
	if err := rt.db.QueryRow("SELECT VERSION() NOT LIKE '%MariaDB%'").Scan(&isJSON); err != nil {
		t.Fatal(err)
	}
	if isJSON {
		rt.fails(`column "v" (json)`) // digits would be lost
	} else if _, err := rt.restore(); err != nil {
		t.Fatal(err) // MariaDB stores the text itself
	}
}

// TestExactRestoreWaits has another transaction that holds a lock for longer
// than the server lets the first attempt wait.
func TestExactRestoreWaits(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v INT")
	rt.exec("INSERT INTO tp_test_exact VALUES (1, 1), (2, 2)")
	rt.archive()
	tx, err := rt.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO tp_test_exact VALUES (2, 3)"); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(1500*time.Millisecond, func() { tx.Rollback() })
	if res, err := rt.restoreWith(withOptions(rt.dsn, "innodb_lock_wait_timeout=1"), "tp_test_exact", false); err != nil || res.Inserted != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
}

// TestExactRestoreGeneratedKey restores MySQL's generated primary key. Without
// it the table would give the rows other keys.
func TestExactRestoreGeneratedKey(t *testing.T) {
	rt := newRestoreTest(t, "id INT")
	rt.supports("SET SESSION sql_generate_invisible_primary_key = ON")
	rt.exec("DROP TABLE tp_test_exact")
	rt.exec("CREATE TABLE tp_test_exact (id INT NOT NULL, UNIQUE KEY (id))")
	rt.exec("INSERT INTO tp_test_exact (my_row_id, id) VALUES (7, 1), (9, 2)")
	rt.archive()
	if res, err := rt.restore(); err != nil || res.Inserted != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
	var n int
	if err := rt.db.QueryRow("SELECT SUM(my_row_id * id) FROM tp_test_exact").Scan(&n); err != nil || n != 25 {
		t.Fatalf("got %d, %v", n, err)
	}
}

// TestExactRestorePeriods checks that the times of a MariaDB row version are
// left to the server, which does not accept them.
func TestExactRestorePeriods(t *testing.T) {
	rt := newRestoreTest(t, "id INT")
	rt.exec("DROP TABLE tp_test_exact")
	rt.supports(`CREATE TABLE tp_test_exact (id INT PRIMARY KEY, v INT, s TIMESTAMP(6) GENERATED ALWAYS AS ROW START,
		e TIMESTAMP(6) GENERATED ALWAYS AS ROW END, PERIOD FOR SYSTEM_TIME (s, e)) WITH SYSTEM VERSIONING`)
	rt.exec("INSERT INTO tp_test_exact (id, v) VALUES (1, 10), (2, 20)")
	rt.archive()
	if res, err := rt.restore(); err != nil || res.Inserted != 2 || rt.count("tp_test_exact") != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
}

// TestExactRestoreNewestVersion archives a row twice, with an edit in between.
func TestExactRestoreNewestVersion(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v VARCHAR(20)")
	for _, version := range []string{"first", "second", "third"} {
		rt.exec("INSERT INTO tp_test_exact VALUES (1, ?), (2, ?), (3, ?)", version, version, version)
		if version == "third" {
			rt.exec("DELETE FROM tp_test_exact WHERE id = 3")
		}
		rt.archive()
	}
	rt.exec("INSERT INTO tp_test_exact VALUES (2, 'in the table')")
	res, err := rt.restore()
	if err != nil || res.Rows != 8 || res.Inserted != 2 || res.Existing != 6 {
		t.Fatalf("%+v, %v", res, err)
	}
	var got string
	if err := rt.db.QueryRow("SELECT GROUP_CONCAT(id, ' ', v ORDER BY id) FROM tp_test_exact").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "1 third,2 in the table,3 second" {
		t.Errorf("got %s", got)
	}
}

// TestExactRestoreRefused changes the table between archiving and restoring, so
// that it cannot hold the rows as they were. The restore must stop with an
// error, and leave none of the chunk's rows.
func TestExactRestoreRefused(t *testing.T) {
	const alter = "ALTER TABLE tp_test_exact "
	for _, tc := range []struct{ name, change, want string }{
		{"shorter text", alter + "MODIFY v VARCHAR(2)", "Data too long"},
		{"other character set", alter + "MODIFY v VARCHAR(20) CHARACTER SET ascii", "insert: Error"},
		{"smaller number", alter + "MODIFY n TINYINT", "Out of range"},
		{"number to text", alter + "MODIFY n VARCHAR(20)", `column "n" of table`},
		{"text to binary", alter + "MODIFY v VARBINARY(20)", `column "v" of table`},
		{"binary to text", alter + "MODIFY b VARCHAR(20)", `column "b" of table`},
		{"fewer decimals", alter + "MODIFY d DECIMAL(10,1)", `column "d" (decimal(10,1))`},
		{"more decimals", alter + "MODIFY d DECIMAL(10,3)", `column "d" (decimal(10,3))`},
		{"DOUBLE to FLOAT", alter + "MODIFY f FLOAT", `column "f" (float) of table "tp_test_exact" was double`},
		{"DATETIME to TIMESTAMP", alter + "MODIFY t TIMESTAMP(6) NULL", `column "t" (timestamp(6)) of table "tp_test_exact" was datetime(6)`},
		{"no fractions of seconds", alter + "MODIFY t DATETIME", `column "t" (datetime)`},
		{"DATETIME to DATE", alter + "MODIFY t DATE", `column "t" (date)`},
		{"not a member", alter + "MODIFY e ENUM('x','y')", "Data truncated"},
		{"not nullable", alter + "MODIFY v VARCHAR(20) NOT NULL", "cannot be null"},
		{"column dropped", alter + "DROP v", `the archive has a column "v"`},
		{"column added", alter + "ADD extra INT DEFAULT 5", `has a column "extra"`},
		{"new expression", alter + "MODIFY g INT AS (n + 2) VIRTUAL", `generated column "g"`},
		{"trigger", "CREATE TRIGGER tp_test_trigger BEFORE INSERT ON tp_test_exact FOR EACH ROW SET NEW.v = LOWER(NEW.v)", `column "v"`},
		{"key trigger", "CREATE TRIGGER tp_test_trigger BEFORE INSERT ON tp_test_exact FOR EACH ROW SET NEW.id = NEW.id + 100", "is not in the table"},
		{"unique value taken", "INSERT INTO tp_test_exact (id, u) VALUES (99, 2)", "same value in a unique index"},
		{"no transactions", alter + "ENGINE = MyISAM", "cannot undo"},
		{"no table", "RENAME TABLE tp_test_exact TO tp_test_gone", "does not exist"},
	} {
		for _, enc := range encoders[:2] {
			t.Run(tc.name+enc.Ext(), func(t *testing.T) {
				rt := newRestoreTest(t, `id INT PRIMARY KEY, n BIGINT, v VARCHAR(20) CHARACTER SET utf8mb4, b VARBINARY(20), d DECIMAL(10,2),
					f DOUBLE, t DATETIME(6), e ENUM('x','z'), u INT, g INT AS (n + 1) VIRTUAL, UNIQUE KEY (u)`)
				rt.enc = enc
				rt.exec(`INSERT INTO tp_test_exact (id, n, v, b, d, f, t, e, u) VALUES (1, 2, 'Ab', 'abcd', 1.5, 0.5, '2024-01-01', 'x', 1),
					(2, 70000, 'Ünï', X'00', 1.25, 0.1234567890123, '2024-01-01 10:00:00.5', 'z', 2), (3, 3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`)
				rt.archive()
				rt.exec(tc.change)
				if tc.name == "no table" {
					defer rt.exec("RENAME TABLE tp_test_gone TO tp_test_exact")
					if _, err := rt.restore(); err == nil || !strings.Contains(err.Error(), tc.want) {
						t.Errorf("got the error %v", err)
					}
					return
				}
				rt.fails(tc.want)
				if tc.name == "unique value taken" {
					return
				}
				// A dry run finds what does not need an insert to be seen.
				if res, err := rt.restoreWith(rt.dsn, "tp_test_exact", true); err == nil && res.Inserted != 3 {
					t.Errorf("dry run: %+v", res)
				}
			})
		}
	}
}

func TestExactRestoreView(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v INT")
	rt.exec("CREATE OR REPLACE VIEW tp_test_view AS SELECT id FROM tp_test_exact")
	defer rt.exec("DROP VIEW tp_test_view")
	if _, err := rt.restoreWith(rt.dsn, "tp_test_view", false); err == nil || !strings.Contains(err.Error(), "is a view") {
		t.Errorf("got the error %v", err)
	}
}

// TestExactRestoreSimilarKeys has keys that are different in the archived table
// and equal in the other one.
func TestExactRestoreSimilarKeys(t *testing.T) {
	rt := newRestoreTest(t, "id VARCHAR(9) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY")
	rt.exec("INSERT INTO tp_test_exact VALUES ('a'), ('b')")
	rt.archive()
	rt.exec("ALTER TABLE tp_test_exact MODIFY id VARCHAR(9) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
	rt.exec("INSERT INTO tp_test_exact VALUES ('A')")
	rt.fails(`has a row with key "A"`)
}

// TestExactRestoreRenamedKey archives a key twice, spelled in two ways that the
// table takes for the same. It cannot hold both, but another table can.
func TestExactRestoreRenamedKey(t *testing.T) {
	const columns = "id VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_%s PRIMARY KEY, v INT"
	rt := newRestoreTest(t, fmt.Sprintf(columns, "general_ci"))
	rt.exec("INSERT INTO tp_test_exact VALUES ('abc', 1), ('q', 1)")
	rt.archive()
	rt.exec("INSERT INTO tp_test_exact VALUES ('ABC', 2)")
	rt.archive()
	if _, err := rt.restore(); err == nil || !strings.Contains(err.Error(), "restore into another table") || !strings.Contains(err.Error(), "utf8mb4_bin") {
		t.Fatalf("got the error %v", err)
	}
	rt.exec("DROP TABLE IF EXISTS tp_test_other")
	rt.exec("CREATE TABLE tp_test_other (" + fmt.Sprintf(columns, "bin") + ")")
	defer rt.exec("DROP TABLE tp_test_other")
	if res, err := rt.restoreWith(rt.dsn, "tp_test_other", false); err != nil || res.Inserted != 3 {
		t.Fatalf("%+v, %v", res, err)
	}
}

// TestExactRestoreChangedType has values that a column of another type returns
// as they were archived, although it stores something else.
func TestExactRestoreChangedType(t *testing.T) {
	for _, tc := range []struct{ from, value, to string }{
		{"DOUBLE", "0.1", "FLOAT"},
		{"FLOAT", "0.1", "DOUBLE"},
		{"TEXT", `'{"b":1.10,  "a":1,"b":2.50}'`, "JSON"},
		{"TIMESTAMP NULL", "'2024-01-01'", "DATETIME"},
	} {
		for _, enc := range encoders[:2] {
			t.Run(tc.from+" to "+tc.to+enc.Ext(), func(t *testing.T) {
				rt := newRestoreTest(t, "id INT PRIMARY KEY, v "+tc.from)
				rt.enc = enc
				rt.exec("INSERT INTO tp_test_exact VALUES (1, " + tc.value + ")")
				rt.archive()
				rt.exec("ALTER TABLE tp_test_exact MODIFY v " + tc.to)
				var isJSON bool
				if err := rt.db.QueryRow("SELECT VERSION() NOT LIKE '%MariaDB%'").Scan(&isJSON); err != nil {
					t.Fatal(err)
				}
				if tc.to == "JSON" && !isJSON {
					t.Skip("MariaDB stores the text itself")
				}
				rt.fails("when the rows were archived")
				if _, err := rt.restoreWith(rt.dsn, "tp_test_exact", true); err == nil {
					t.Error("a dry run does not find it")
				}
			})
		}
	}
}

// TestExactRestoreJSONZero has a DOUBLE of -0.0 inside JSON. MySQL 5.7 returns it
// as -0, which it reads as an integer without a sign.
func TestExactRestoreJSONZero(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v JSON")
	rt.exec(`INSERT INTO tp_test_exact VALUES (1, '[-0.0, 1, "-0"]')`)
	rt.keep()
	rt.archive()
	if res, err := rt.restore(); err != nil || res.Inserted != 1 {
		t.Fatalf("%+v, %v", res, err)
	}
	rt.matchesKept("tp_test_exact")
}

// TestExactRestoreFloatLimits has the largest values of FLOAT(M,D), which are
// stored as slightly more than the server accepts.
func TestExactRestoreFloatLimits(t *testing.T) {
	var columns, limits, lowest []string
	for digits := 1; digits <= 24; digits++ {
		for _, typ := range []string{"FLOAT", "DOUBLE"} {
			decimals := digits % 5
			columns = append(columns, fmt.Sprintf("%s%d %s(%d,%d)", typ[:1], digits, typ, digits, decimals))
			limit := strings.Repeat("9", digits-decimals) + "." + strings.Repeat("9", decimals)
			if decimals == digits {
				limit = "0" + limit
			}
			limits, lowest = append(limits, limit), append(lowest, "-"+limit)
		}
	}
	rt := newRestoreTest(t, "id INT PRIMARY KEY, "+strings.Join(columns, ", "))
	rt.exec("INSERT INTO tp_test_exact VALUES (1, " + strings.Join(limits, ",") + "), (2, " + strings.Join(lowest, ",") + ")")
	rt.keep()
	rt.archive()
	if res, err := rt.restore(); err != nil || res.Inserted != 2 {
		t.Fatalf("%+v, %v", res, err)
	}
	rt.matchesKept("tp_test_exact")

	// A value above the limit must not become the limit.
	rt.exec("DROP TABLE tp_test_exact")
	rt.exec("CREATE TABLE tp_test_exact (id INT PRIMARY KEY, v FLOAT)")
	rt.exec("INSERT INTO tp_test_exact VALUES (3, 123456)")
	rt.archive()
	rt.exec("ALTER TABLE tp_test_exact MODIFY v FLOAT(5,2)")
	if _, err := rt.restore(); err == nil || !strings.Contains(err.Error(), `column "v" (float(5,2))`) || rt.count("tp_test_exact") != 0 {
		t.Errorf("got the error %v", err)
	}
}

func TestExactRestoreForeignKeys(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, parent INT")
	rt.exec("DROP TABLE IF EXISTS tp_test_parent")
	rt.exec("CREATE TABLE tp_test_parent (id INT PRIMARY KEY)")
	rt.exec("ALTER TABLE tp_test_exact ADD FOREIGN KEY (parent) REFERENCES tp_test_parent (id)")
	defer func() {
		rt.exec("DROP TABLE tp_test_exact")
		rt.exec("DROP TABLE tp_test_parent")
	}()
	rt.exec("INSERT INTO tp_test_parent VALUES (1), (2)")
	rt.exec("INSERT INTO tp_test_exact VALUES (1, 1), (2, 2), (3, NULL)")
	rt.keep()
	rt.archive()
	rt.exec("DELETE FROM tp_test_parent WHERE id = 2")
	rt.fails("restore that one first")

	// Only the DSN can turn the check off.
	if res, err := rt.restoreWith(withOptions(rt.dsn, "foreign_key_checks=0"), "tp_test_exact", false); err != nil || res.Inserted != 3 {
		t.Fatalf("%+v, %v", res, err)
	}
	rt.exec("DELETE FROM tp_test_exact")
	rt.exec("INSERT INTO tp_test_parent VALUES (2)")
	if res, err := rt.restore(); err != nil || res.Inserted != 3 {
		t.Fatalf("%+v, %v", res, err)
	}
	rt.matchesKept("tp_test_exact")
}

// TestExactRestoreDSNModes checks that the DSN cannot weaken the restore.
func TestExactRestoreDSNModes(t *testing.T) {
	rt := newRestoreTest(t, "id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(9), d DATE")
	rt.exec("INSERT INTO tp_test_exact VALUES (0, 'long text', '0000-00-00')")
	rt.archive()
	dsn := withOptions(rt.dsn, "sql_mode=%27NO_ZERO_DATE%27&unique_checks=0&maxAllowedPacket=1024")
	rt.exec("ALTER TABLE tp_test_exact MODIFY v VARCHAR(3)")
	if _, err := rt.restoreWith(dsn, "tp_test_exact", false); err == nil || !strings.Contains(err.Error(), "Data too long") {
		t.Errorf("got the error %v", err)
	}
	rt.exec("ALTER TABLE tp_test_exact MODIFY v VARCHAR(9)")
	if res, err := rt.restoreWith(dsn, "tp_test_exact", false); err != nil || res.Inserted != 1 {
		t.Errorf("%+v, %v", res, err)
	}
}

// TestExactRestoreLargeChunks needs several inserts for one chunk: because of
// the number of parameters, and because of the size of a packet.
func TestExactRestoreLargeChunks(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, a INT, b INT, body LONGBLOB")
	ctx := context.Background()
	target := func() *Target {
		tg, err := OpenTarget(ctx, TargetConfig{DSN: rt.dsn, Table: "tp_test_exact", Key: "id"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { tg.Close() })
		return tg
	}
	tg := target()
	rows := &core.Chunk{Columns: tg.Columns()}
	for i := range 40000 {
		rows.Rows = append(rows.Rows, []any{int64(i), int64(-i), nil, []byte{byte(i)}})
	}
	if n, err := tg.InsertChunk(ctx, rows); err != nil || n != 40000 || rt.count("tp_test_exact") != 40000 {
		t.Fatalf("inserted %d rows, %v", n, err)
	}
	// Each value is almost as large as the server accepts, or about 15 MB.
	size := min(tg.maxPacket, 16<<20) - 1<<16
	wide := &core.Chunk{Columns: tg.Columns()}
	for i := range 3 {
		wide.Rows = append(wide.Rows, []any{int64(-1 - i), int64(1), int64(2), make([]byte, size)})
	}
	if n, err := tg.InsertChunk(ctx, wide); err != nil || n != 3 {
		t.Fatalf("inserted %d wide rows, %v", n, err)
	}
	// A failure in a later insert undoes the earlier ones.
	rt.exec("DELETE FROM tp_test_exact")
	wide.Rows[2][3] = make([]byte, tg.maxPacket+1)
	if _, err := tg.InsertChunk(ctx, wide); err == nil || !strings.Contains(err.Error(), "max_allowed_packet") {
		t.Errorf("got the error %v", err)
	}
	rt.exec("CREATE UNIQUE INDEX a ON tp_test_exact (a)")
	rows.Rows[39999][1] = int64(0)
	if _, err := target().InsertChunk(ctx, rows); err == nil || rt.count("tp_test_exact") != 0 {
		t.Errorf("%d rows are left after a failure, error %v", rt.count("tp_test_exact"), err)
	}
}

// TestExactRestoreGrants checks which rights the README asks for.
func TestExactRestoreGrants(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v INT")
	rt.exec("INSERT INTO tp_test_exact VALUES (1, 1), (2, 2)")
	rt.archive()
	rt.exec("DROP USER IF EXISTS tp_test_restore")
	rt.exec("CREATE USER tp_test_restore IDENTIFIED BY 'test'")
	defer rt.exec("DROP USER tp_test_restore")
	user, err := mysql.ParseDSN(rt.dsn)
	if err != nil {
		t.Fatal(err)
	}
	user.User, user.Passwd = "tp_test_restore", "test"

	rt.exec("GRANT SELECT ON tp_test_exact TO tp_test_restore")
	if res, err := rt.restoreWith(user.FormatDSN(), "tp_test_exact", true); err != nil || res.Inserted != 2 {
		t.Errorf("a dry run needs no INSERT: %+v, %v", res, err)
	}
	if _, err := rt.restoreWith(user.FormatDSN(), "tp_test_exact", false); !serverError(err, 1142) {
		t.Errorf("restored without INSERT: %v", err)
	}
	rt.exec("GRANT INSERT ON tp_test_exact TO tp_test_restore")
	if res, err := rt.restoreWith(user.FormatDSN(), "tp_test_exact", false); err != nil || res.Inserted != 2 {
		t.Errorf("%+v, %v", res, err)
	}
}

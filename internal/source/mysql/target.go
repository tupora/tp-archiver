package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
)

// TargetConfig describes the table to restore into.
type TargetConfig struct {
	DSN   string
	Table string
	// Key is the column that the rows were archived by.
	Key    string
	Logger *slog.Logger
}

// Target implements core.Target.
//
// Whatever could change a value on its way back is caught in one place: before
// a transaction is committed, its rows are read again in the same way as for
// archiving, and compared with the archive.
type Target struct {
	// s describes the table and reads it as the archiver does.
	s *Source
	// maxPacket is the largest packet that the server accepts, in bytes.
	maxPacket int
	kinds     []core.Column
	// periods has the columns with the time in which a row version was valid,
	// which MariaDB sets when a row is inserted.
	periods map[string]bool
}

const (
	// strictMode makes the server refuse what it would otherwise change. What
	// can be in a table must be accepted though: zero dates, dates such as
	// February 31st, and an auto-increment value of zero.
	strictMode = "STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO,ALLOW_INVALID_DATES,NO_ENGINE_SUBSTITUTION"
	// looseMode is only for rows with an invalid ENUM value, see hasBadEnum.
	looseMode = "NO_AUTO_VALUE_ON_ZERO,ALLOW_INVALID_DATES,NO_ENGINE_SUBSTITUTION"
)

// targetConnector prepares every connection for writing. This comes after the
// options of the DSN, so that those cannot change it.
type targetConnector struct{ driver.Connector }

func (c targetConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	ex, ok := conn.(driver.ExecerContext)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("cannot execute with a %T", conn)
	}
	// Without them, InnoDB may accept duplicates in a unique index.
	if _, err := ex.ExecContext(ctx, "SET @@session.unique_checks = 1", nil); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// OpenTarget connects to the server and checks that rows can be restored into
// the table.
func OpenTarget(ctx context.Context, cfg TargetConfig) (*Target, error) {
	conn, err := connector(cfg.DSN, func(c *mysql.Config) {
		c.MaxAllowedPacket = 0 // use the server's limit
	})
	if err != nil {
		return nil, fmt.Errorf("mysql target: %w", err)
	}
	t := &Target{s: &Source{
		cfg: Config{DSN: cfg.DSN, Table: cfg.Table, Key: cfg.Key},
		db:  sql.OpenDB(targetConnector{checkedConnector{conn, []sessionCheck{checkValues}}}),
	}}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	if err := t.prepare(ctx, log); err != nil {
		return nil, errors.Join(fmt.Errorf("mysql target: %w", err), t.Close())
	}
	return t, nil
}

func (t *Target) prepare(ctx context.Context, log *slog.Logger) error {
	if err := t.s.db.PingContext(ctx); err != nil {
		return err
	}
	versioned, err := t.checkTable(ctx)
	if err != nil {
		return err
	}
	if _, err := t.s.refresh(ctx); err != nil {
		return err
	}
	if versioned {
		if t.periods, err = t.findPeriods(ctx); err != nil {
			return err
		}
	}
	none, err := t.read(ctx, t.s.db, "LIMIT 0")
	if err != nil {
		return err
	}
	t.kinds = none.Columns
	if _, err := position(none, t.s.cfg.Key); err != nil {
		return err
	}
	var foreignKeys bool
	if err := t.s.db.QueryRowContext(ctx, "SELECT @@max_allowed_packet, @@foreign_key_checks").Scan(&t.maxPacket, &foreignKeys); err != nil {
		return err
	}
	if !foreignKeys {
		log.Warn("foreign_key_checks is off, so rows are restored even if the rows that their foreign keys refer to are missing", "table", t.s.cfg.Table)
	}
	return nil
}

// checkTable makes sure that a failed chunk can be undone, and that rows cannot
// lose columns that a view hides. It reports whether MariaDB keeps versions of
// the rows.
func (t *Target) checkTable(ctx context.Context) (versioned bool, err error) {
	var kind, engine, transactions sql.NullString
	err = t.s.db.QueryRowContext(ctx, `SELECT t.TABLE_TYPE, t.ENGINE, e.TRANSACTIONS FROM information_schema.TABLES t
		LEFT JOIN information_schema.ENGINES e ON e.ENGINE = t.ENGINE
		WHERE t.TABLE_SCHEMA = DATABASE() AND t.TABLE_NAME = ?`, t.s.cfg.Table).Scan(&kind, &engine, &transactions)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, fmt.Errorf("table %q does not exist in the database of the DSN, or the user has no rights to it; "+
			"create it with the same columns as the archived table", t.s.cfg.Table)
	case err != nil:
		return false, fmt.Errorf("look up table: %w", err)
	case strings.Contains(kind.String, "VIEW"):
		return false, fmt.Errorf("%q is a view; restore into a table", t.s.cfg.Table)
	case transactions.String != "YES":
		return false, fmt.Errorf("table %q uses the engine %s, which cannot undo an insert that went wrong; restore into an InnoDB table",
			t.s.cfg.Table, cmp.Or(engine.String, "(unknown)"))
	}
	return kind.String == "SYSTEM VERSIONED", nil
}

func (t *Target) findPeriods(ctx context.Context) (map[string]bool, error) {
	rows, err := t.s.db.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND GENERATION_EXPRESSION IN ('ROW START', 'ROW END')`, t.s.cfg.Table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	periods := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		periods[name] = true
	}
	return periods, rows.Err()
}

// read selects all columns of the table. The columns are named, so that the
// result has the same ones even if the table changes.
func (t *Target) read(ctx context.Context, db querier, rest string, args ...any) (*core.Chunk, error) {
	names := make([]string, len(t.s.columns))
	for i, c := range t.s.columns {
		names[i] = quote(c.name)
	}
	q := "SELECT " + t.s.fields(strings.Join(names, ", "), true) + " FROM " + quote(t.s.cfg.Table) + " " + rest
	chunk, _, err := t.s.queryOn(ctx, db, q, args, 0)
	return chunk, err
}

// Columns implements core.Target.
func (t *Target) Columns() []core.Column { return t.kinds }

// Close implements core.Target.
func (t *Target) Close() error { return t.s.Close() }

// plan is a chunk whose columns have been matched with those of the table.
type plan struct {
	rows [][]any
	keys []any
	// insert and compare list columns as pairs of indexes, in the table and in
	// a row of the archive.
	insert, compare [][2]int
}

// plan matches the columns by name and converts the values to the kinds of the
// table's columns.
func (t *Target) plan(ctx context.Context, c *core.Chunk) (*plan, error) {
	changed, err := t.s.refresh(ctx)
	if err != nil {
		return nil, err
	}
	if changed {
		return nil, fmt.Errorf("the columns of table %q were changed during the restore; run it again", t.s.cfg.Table)
	}
	p := &plan{rows: c.Rows}
	for _, col := range c.Columns {
		if _, found := find(t.s.columns, col.Name); !found {
			return nil, fmt.Errorf("the archive has a column %q, and table %q has not; restore into a table that has the same columns as the archive",
				col.Name, t.s.cfg.Table)
		}
	}
	for i, col := range t.s.columns {
		from := slices.IndexFunc(c.Columns, func(a core.Column) bool { return strings.EqualFold(a.Name, col.name) })
		if from < 0 {
			if col.generated {
				continue
			}
			return nil, fmt.Errorf("table %q has a column %q, and the archive has not, so its values are not known; "+
				"restore into a table that has the same columns as the archive", t.s.cfg.Table, col.name)
		}
		if t.periods[col.name] {
			continue
		}
		if archived := c.Columns[from].Type; changesMeaning(archived, col.sqlType) {
			return nil, fmt.Errorf("column %q (%s) of table %q was %s when the rows were archived, so the values would not be the same; "+
				"restore into a table where the column has that type", col.name, col.sqlType, t.s.cfg.Table, archived)
		}
		if !col.generated {
			p.insert = append(p.insert, [2]int{i, from})
		}
		p.compare = append(p.compare, [2]int{i, from})
		for _, row := range c.Rows {
			if row[from], err = asKind(row[from], t.kinds[i].Kind); err != nil {
				return nil, fmt.Errorf("column %q of table %q has another type than the archived one: %w", col.name, t.s.cfg.Table, err)
			}
		}
	}
	key, err := position(c, t.s.cfg.Key)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, row := range c.Rows {
		id := fmt.Sprint(row[key])
		if seen[id] {
			return nil, fmt.Errorf("two rows have the key %s, so column %q does not identify a row", id, t.s.cfg.Key)
		}
		seen[id] = true
		p.keys = append(p.keys, row[key])
	}
	return p, nil
}

// asKind converts an integer between signed and unsigned if it stays the same
// number, and refuses other conversions.
func asKind(v any, kind core.Kind) (any, error) {
	ok := false
	var got core.Kind
	switch x := v.(type) {
	case nil:
		return nil, nil
	case string:
		ok = kind == core.KindString
	case []byte:
		got, ok = core.KindBytes, kind == core.KindBytes
	case float64:
		got, ok = core.KindFloat, kind == core.KindFloat
	case int64:
		if kind == core.KindUint && x >= 0 {
			return uint64(x), nil
		}
		got, ok = core.KindInt, kind == core.KindInt
	case uint64:
		if kind == core.KindInt && x <= 1<<63-1 {
			return int64(x), nil
		}
		got, ok = core.KindUint, kind == core.KindUint
	}
	if !ok {
		return nil, fmt.Errorf("a value of kind %s does not fit kind %s", got, kind)
	}
	return v, nil
}

const (
	// maxPlaceholders is how many parameters one statement can have.
	maxPlaceholders = 65535
	// maxBatch is about how many bytes one insert has. The rows are in memory
	// twice more for each insert: as its parameters, and when read again.
	maxBatch = 4 << 20
	// maxKeys is how many keys are looked up at once. With many more, MySQL
	// reads the whole table instead of using the index.
	maxKeys = 10000
)

// batches divides the rows so that each batch fits one insert. The driver sends
// values that are too large for that in packets of their own.
func (t *Target) batches(p *plan) ([][2]int, error) {
	var out [][2]int
	start, size := 0, 0
	maxBytes := min(maxBatch, t.maxPacket/2)
	maxRows := min(maxKeys, maxPlaceholders/max(1, len(p.insert)))
	for n, row := range p.rows {
		bytes := 0
		for _, col := range p.insert {
			v := sizeOf(row[col[1]])
			if v > t.maxPacket {
				return nil, fmt.Errorf("the row with key %v has a value of %d bytes in column %q, and max_allowed_packet of the server is %d; raise it",
					p.keys[n], v, t.s.columns[col[0]].name, t.maxPacket)
			}
			bytes += v
		}
		if n > start && (n-start >= maxRows || size+bytes > maxBytes) {
			out = append(out, [2]int{start, n})
			start, size = n, 0
		}
		size += bytes
	}
	return append(out, [2]int{start, len(p.rows)}), nil
}

// slice returns the part of the plan with rows from and up to, but without to.
func (p *plan) slice(from, to int) *plan {
	return &plan{p.rows[from:to], p.keys[from:to], p.insert, p.compare}
}

// CountExisting implements core.Target.
func (t *Target) CountExisting(ctx context.Context, c *core.Chunk) (int64, error) {
	p, err := t.plan(ctx, c)
	if err != nil {
		return 0, err
	}
	n := int64(0)
	for keys := range slices.Chunk(p.keys, maxKeys) {
		found, err := t.existing(ctx, t.s.db, keys)
		if err != nil {
			return 0, err
		}
		n += int64(len(found))
	}
	return n, nil
}

// InsertChunk implements core.Target. Deadlocks and lock timeouts are retried.
func (t *Target) InsertChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	p, err := t.plan(ctx, c)
	if err != nil {
		return 0, err
	}
	batches, err := t.batches(p)
	if err != nil {
		return 0, err
	}
	for attempt := 1; ; attempt++ {
		n, err := t.insertAll(ctx, p, batches)
		// 1020 is what MariaDB reports instead of waiting for a changed row.
		retryable := serverError(err, 1213) || serverError(err, 1205) || serverError(err, 1020)
		if !retryable || attempt == 5 {
			return n, explain(err)
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

func (t *Target) insertAll(ctx context.Context, p *plan, batches [][2]int) (int64, error) {
	tx, err := t.s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// An earlier attempt may have failed on this connection in another mode.
	if err := setMode(ctx, tx, strictMode); err != nil {
		return 0, err
	}
	total := int64(0)
	for _, b := range batches {
		n, err := t.insertBatch(ctx, tx, p.slice(b[0], b[1]))
		if err != nil {
			return 0, err
		}
		total += n
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return total, nil
}

func (t *Target) insertBatch(ctx context.Context, tx *sql.Tx, p *plan) (int64, error) {
	found, err := t.existing(ctx, tx, p.keys)
	if err != nil {
		return 0, err
	}
	good, bad := &plan{insert: p.insert, compare: p.compare}, &plan{insert: p.insert, compare: p.compare}
	for i, row := range p.rows {
		if found[fmt.Sprint(p.keys[i])] {
			continue
		}
		to := good
		if t.hasBadEnum(p, row) {
			to = bad
		}
		to.rows, to.keys = append(to.rows, row), append(to.keys, p.keys[i])
	}
	if err := t.insert(ctx, tx, good); err != nil {
		return 0, err
	}
	if len(bad.rows) > 0 {
		if err := t.insertLoose(ctx, tx, bad); err != nil {
			return 0, err
		}
	}
	return int64(len(good.rows) + len(bad.rows)), nil
}

// existing returns which of the keys are in the table.
func (t *Target) existing(ctx context.Context, db querier, keys []any) (map[string]bool, error) {
	q := "SELECT " + t.s.fields(quote(t.s.cfg.Key), false) + " FROM " + quote(t.s.cfg.Table) + " WHERE " + t.keyIn(len(keys))
	c, _, err := t.s.queryOn(ctx, db, q, keys, 0)
	if err != nil {
		return nil, fmt.Errorf("look up keys: %w", err)
	}
	asked := map[string]bool{}
	for _, key := range keys {
		asked[fmt.Sprint(key)] = true
	}
	found := map[string]bool{}
	for _, row := range c.Rows {
		id := fmt.Sprint(row[0])
		if !asked[id] {
			// A collation can take two texts for the same key. The row in the
			// table may then be another one than the archived row.
			return nil, fmt.Errorf("the table has a row with key %q, which its collation takes for the same as a different key in the archive; "+
				"restore into another table where the collation of column %q tells them apart, such as utf8mb4_bin, and copy the rows that you want from there",
				id, t.s.cfg.Key)
		}
		found[id] = true
	}
	return found, nil
}

func (t *Target) keyIn(n int) string {
	param := t.s.param(t.s.cfg.Key)
	return quote(t.s.cfg.Key) + " IN (" + param + strings.Repeat(","+param, n-1) + ")"
}

// insert adds the rows, reads them again, and compares them with the archive.
func (t *Target) insert(ctx context.Context, tx *sql.Tx, p *plan) error {
	if len(p.rows) == 0 {
		return nil
	}
	names, params := make([]string, len(p.insert)), make([]string, len(p.insert))
	for i, col := range p.insert {
		c := t.s.columns[col[0]]
		names[i], params[i] = quote(c.name), "?"
		if strings.HasPrefix(c.sqlType, "vector") {
			// Parameters are sent as text, and this type refuses text that is
			// not a list of numbers.
			params[i] = "CAST(? AS BINARY)"
		}
	}
	args := make([]any, 0, len(p.rows)*len(p.insert))
	for _, row := range p.rows {
		for _, col := range p.insert {
			args = append(args, t.argument(row[col[1]], col[0]))
		}
	}
	row := "(" + strings.Join(params, ",") + ")"
	q := "INSERT INTO " + quote(t.s.cfg.Table) + " (" + strings.Join(names, ", ") + ") VALUES " +
		row + strings.Repeat(","+row, len(p.rows)-1)
	if _, err := tx.ExecContext(ctx, q, args...); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return t.compare(ctx, tx, p)
}

// argument returns what is sent for a value of a column. It can be another
// spelling than the archive's, if the server would store something else for that.
func (t *Target) argument(v any, column int) any {
	sqlType := t.s.columns[column].sqlType
	switch x := v.(type) {
	case string:
		if sqlType == "json" {
			return signedZeros(x)
		}
	case float64:
		if strings.HasPrefix(sqlType, "float") {
			// The archive has the shortest number that stands for the FLOAT. The
			// FLOAT itself is sent, so that the server has nothing to round.
			f, err := strconv.ParseFloat(strconv.FormatFloat(x, 'g', -1, 64), 32)
			if err != nil {
				return v // too large, for the server to report
			}
			x = f
		}
		// The largest values of a FLOAT(M,D) can be stored as slightly more than
		// its limit. The server accepts only the limit, and rounds it to them. If
		// the value was not one of those, comparing it later finds that.
		if limit := floatLimit(sqlType); limit > 0 && math.Abs(x) > limit {
			return math.Copysign(limit, x)
		}
		return x
	}
	return v
}

// floatLimit returns the largest number that a FLOAT(M,D) or DOUBLE(M,D) accepts,
// computed in the same way as in the server. It is zero for other types.
func floatLimit(sqlType string) float64 {
	_, size, _ := strings.Cut(sqlType, "(")
	var digits, decimals int
	if n, _ := fmt.Sscanf(size, "%d,%d)", &digits, &decimals); n != 2 {
		return 0
	}
	return math.Pow10(digits-decimals) - 1/math.Pow10(decimals)
}

// compare returns an error unless the table now has exactly these rows.
func (t *Target) compare(ctx context.Context, tx *sql.Tx, p *plan) error {
	got, err := t.read(ctx, tx, "WHERE "+t.keyIn(len(p.keys)), p.keys...)
	if err != nil {
		return fmt.Errorf("read restored rows: %w", err)
	}
	key, err := position(got, t.s.cfg.Key)
	if err != nil {
		return fmt.Errorf("read restored rows: %w", err)
	}
	stored := map[string][]any{}
	for _, row := range got.Rows {
		stored[fmt.Sprint(row[key])] = row
	}
	for i, row := range p.rows {
		now := stored[fmt.Sprint(p.keys[i])]
		if now == nil {
			return fmt.Errorf("the row with key %v was inserted but is not in the table; does a trigger change it?", p.keys[i])
		}
		for _, col := range p.compare {
			c := t.s.columns[col[0]]
			if same(row[col[1]], now[col[0]], c.sqlType) {
				continue
			}
			if c.generated {
				return fmt.Errorf("the generated column %q of the row with key %v has another value than in the archive; has its expression changed? "+
					"To restore the archived value, restore into a table where it is an ordinary column", c.name, p.keys[i])
			}
			return fmt.Errorf("column %q (%s) of the row with key %v would not get the archived value; does its type differ from the archived table, or does a trigger change it?",
				c.name, c.sqlType, p.keys[i])
		}
	}
	return nil
}

// insertLoose is insert without strict mode. What it stores is compared with
// the archive all the same.
func (t *Target) insertLoose(ctx context.Context, tx *sql.Tx, p *plan) error {
	if err := setMode(ctx, tx, looseMode); err != nil {
		return err
	}
	if err := t.insert(ctx, tx, p); err != nil {
		return err
	}
	return setMode(ctx, tx, strictMode)
}

func setMode(ctx context.Context, tx *sql.Tx, mode string) error {
	_, err := tx.ExecContext(ctx, "SET @@session.sql_mode = '"+mode+"'")
	return err
}

// hasBadEnum reports whether a row has the value that an ENUM gets when an
// invalid one is stored without strict mode. It reads as an empty text, and in
// strict mode the server does not accept it in any form.
func (t *Target) hasBadEnum(p *plan, row []any) bool {
	return slices.ContainsFunc(p.insert, func(col [2]int) bool {
		sqlType := t.s.columns[col[0]].sqlType
		return row[col[1]] == "" && strings.HasPrefix(sqlType, "enum(") && !hasEmptyMember(sqlType)
	})
}

// hasEmptyMember reports whether an empty text is a regular member of an ENUM.
func hasEmptyMember(sqlType string) bool {
	quoted := false
	length := 0
	for i := len("enum("); i < len(sqlType); i++ {
		switch {
		case sqlType[i] != '\'':
			length++
		case !quoted:
			quoted, length = true, 0
		case i+1 < len(sqlType) && sqlType[i+1] == '\'':
			length++ // a doubled quote stands for one
			i++
		default:
			if length == 0 {
				return true
			}
			quoted = false
		}
	}
	return false
}

// explain adds what to do to errors that depend on other rows.
func explain(err error) error {
	switch {
	case serverError(err, 1062):
		return fmt.Errorf("%w; a row with another key has the same value in a unique index, or the key was inserted just now; "+
			"change or remove that row and run the restore again, or restore into another table", err)
	case serverError(err, 1452), serverError(err, 1216):
		return fmt.Errorf("%w; the row that a foreign key refers to is missing, so restore that one first; "+
			"if it is in the same table and in an older chunk, see the README about foreign keys", err)
	}
	return err
}

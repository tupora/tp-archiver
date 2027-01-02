// Package mysql is a source for MySQL and MySQL-compatible servers.
//
// It has two ways of finding eligible rows. By default it walks the key in
// bounded windows, so a query never scans more than ScanWindow keys however
// few rows match. With OrderBy it walks a secondary index instead, reading
// only the rows that match. Rows are deleted by key in both cases. Split
// divides either walk between several readers.
//
// Rows that other rows refer to through a foreign key are left out of both
// walks, and checked again in the transaction that deletes.
package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"

	"github.com/tupora/tp-archiver/internal/core"
)

// Config describes the table to archive from.
type Config struct {
	DSN string
	// ReplicaDSN is optional. When set, Lag reports that replica's delay.
	ReplicaDSN string
	Table      string
	// Key is a single indexed, unique, non-binary column, usually the primary key.
	Key string
	// Where is an optional SQL condition selecting the rows to archive.
	Where string
	// OrderBy is an optional indexed column to walk instead of Key. It should
	// be the column that Where filters on, such as created_at.
	OrderBy string
	// ScanWindow is how many keys one query may scan when OrderBy is empty.
	ScanWindow int
	// Deletes says that rows will be deleted. On servers that forget the
	// auto-increment counter at restart, the row with the highest key is then
	// left alone, because deleting it could cause its key to be used again.
	Deletes bool
	// Purge says that no copy of the rows is kept, so it does not matter if
	// some columns cannot be read.
	Purge bool
	// KeysOnly reads only the columns that rows are walked by, which is enough
	// to delete them.
	KeysOnly bool
	// LoadRows makes DeleteChunk use a second connection to load rows that are
	// spread over the table ahead of the delete. It is meant for KeysOnly,
	// because otherwise reading the chunk has loaded them. It has no effect on
	// a server with little memory.
	LoadRows bool
	// MaxChunkBytes ends a chunk early when its values take about this much
	// memory. A chunk always has at least one row. Zero disables.
	MaxChunkBytes int
	// IgnoreForeignKeys deletes rows even if other rows refer to them. Without
	// it, such rows are neither read nor deleted, if Deletes is set.
	IgnoreForeignKeys bool
	// Logger is told which foreign keys are honoured. Nil means slog.Default.
	Logger *slog.Logger
}

// Source implements core.Splitter.
type Source struct {
	cfg     Config
	db      *sql.DB
	replica *sql.DB
	// keepFrom is a key from which on rows must not be touched, or nil.
	keepFrom any
	// loadAhead is LoadRows, unless the server has too little memory for it.
	loadAhead bool
	// windowEnd is the last key of the current scan window, or nil if the
	// next read has to find a new one.
	windowEnd any
	// columns are those of the table, as last described.
	columns []column
	// checked says that text in some columns has to be checked, see fields.
	checked bool
	// keyParam stands for a key in a delete. It is set once, because rows are
	// deleted while a reader may be replacing columns.
	keyParam string
	// references are the foreign keys that refer to the table. If there are any,
	// a delete locks rows in the parentLocks first. keyIndex makes it find the
	// rows by the index of the key.
	references  []reference
	parentLocks []parentLock
	keyIndex    string
	// fits is how many rows like the last ones fit in MaxChunkBytes, or zero
	// before the first read. All parts share it.
	fits *atomic.Int64

	// A part is a copy of the Source that reads only the rows after one cursor,
	// up to and including another. Both are nil for the whole table, and after
	// is also nil for the first part.
	after, through any
	finished       bool // the part has been read to its end
}

// Open connects to the server and checks that it is reachable.
func Open(ctx context.Context, cfg Config) (*Source, error) {
	var checks []sessionCheck
	if cfg.keepsReferred() {
		checks = append(checks, checkForDeletes)
	}
	db, err := connect(ctx, cfg.DSN, checks...)
	if err != nil {
		return nil, fmt.Errorf("mysql source: %w", err)
	}
	s := &Source{cfg: cfg, db: db, fits: new(atomic.Int64)}
	if err := s.prepare(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("mysql source: %w", err), s.Close())
	}
	return s, nil
}

// keepsReferred reports whether rows that other rows refer to must stay.
func (c Config) keepsReferred() bool { return c.Deletes && !c.IgnoreForeignKeys }

func (s *Source) prepare(ctx context.Context) error {
	var err error
	if s.cfg.ReplicaDSN != "" {
		if s.replica, err = connect(ctx, s.cfg.ReplicaDSN); err != nil {
			return fmt.Errorf("replica: %w", err)
		}
	}
	if _, err := s.refresh(ctx); err != nil {
		return err
	}
	s.keyParam = s.param(s.cfg.Key)
	if !s.cfg.Deletes {
		return nil
	}
	if s.cfg.keepsReferred() {
		if err := s.prepareReferences(ctx); err != nil {
			return err
		}
	}
	s.loadAhead = s.cfg.LoadRows && s.canLoadRows(ctx)
	var version string
	if err := s.db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return err
	}
	if !remembersAutoIncrement(version) {
		key := quote(s.cfg.Key)
		last, err := s.query(ctx, "SELECT "+s.fields(key, false)+" FROM "+quote(s.cfg.Table)+" ORDER BY "+key+" DESC LIMIT 1", nil)
		if err != nil {
			return err
		}
		if last.Len() > 0 {
			s.keepFrom = last.Rows[0][0]
		}
	}
	return nil
}

// remembersAutoIncrement reports whether the server keeps the auto-increment
// counter across restarts: MySQL since 8.0, MariaDB since 10.2.4 (treated as
// 10.3 here).
func remembersAutoIncrement(version string) bool {
	var major, minor int
	if _, err := fmt.Sscanf(version, "%d.%d", &major, &minor); err != nil {
		return false
	}
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return major > 10 || major == 10 && minor >= 3
	}
	return major >= 8
}

func connect(ctx context.Context, dsn string, checks ...sessionCheck) (*sql.DB, error) {
	db, err := open(dsn, checks...)
	if err != nil {
		return nil, err
	}
	// Every reader and worker should keep its connection between queries. The
	// default is to keep two.
	db.SetMaxIdleConns(64)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func quote(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

// between builds the conditions for the rows after one cursor, up to and
// including another. Either may be nil.
func (s *Source) between(after, through any) (conds []string, args []any, err error) {
	key, col := quote(s.cfg.Key), quote(s.cfg.OrderBy)
	add := func(cursor any, keyCond string, orderConds ...string) {
		if cursor == nil || err != nil {
			return
		}
		if s.cfg.OrderBy == "" {
			conds = append(conds, keyCond)
			args = append(args, cursor)
			return
		}
		pos, ok := cursor.([]any)
		if !ok || len(pos) != 2 {
			err = fmt.Errorf("invalid cursor %v", cursor)
			return
		}
		// The first condition is implied by the second. It is there because
		// MySQL can turn it into an index range.
		conds = append(conds, orderConds...)
		args = append(args, pos[0], pos[0], pos[1])
	}
	k, c := s.param(s.cfg.Key), s.param(s.cfg.OrderBy)
	add(after, key+" > "+k, col+" >= "+c, "("+col+" > "+c+" OR "+key+" > "+k+")")
	add(through, key+" <= "+k, col+" <= "+c, "("+col+" < "+c+" OR "+key+" <= "+k+")")
	return conds, args, err
}

// order lists the columns that rows are walked by, each followed by suffix.
func (s *Source) order(suffix string) string {
	key := quote(s.cfg.Key) + suffix
	if s.cfg.OrderBy == "" {
		return key
	}
	return quote(s.cfg.OrderBy) + suffix + ", " + key
}

// selectQuery builds the read for one chunk.
func (s *Source) selectQuery(cursor, through any, limit int) (string, []any, error) {
	var conds []string
	var args []any
	if s.cfg.Where != "" {
		conds = append(conds, "("+s.cfg.Where+")")
	}
	if s.keepFrom != nil {
		conds = append(conds, quote(s.cfg.Key)+" < "+s.param(s.cfg.Key))
		args = append(args, s.keepFrom)
	}
	walk, walkArgs, err := s.between(cursor, through)
	if err != nil {
		return "", nil, err
	}
	conds, args = append(conds, walk...), append(args, walkArgs...)
	if len(s.references) > 0 {
		conds = append(conds, s.notReferred(""))
	}
	list := "*"
	for _, c := range s.columns {
		// A purge keeps no copy, and its user may have no right to read them all.
		if c.invisible && (!s.cfg.Purge || s.walkedBy(c.name)) {
			list += ", " + quote(c.name)
		}
	}
	cols := s.fields(list, true)
	if s.cfg.KeysOnly {
		cols = s.fields(s.order(""), false)
	}
	q := "SELECT " + cols + " FROM " + quote(s.cfg.Table)
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	return q + " ORDER BY " + s.order("") + " LIMIT ?", append(args, limit), nil
}

// keyParams stands for n keys in a delete.
func (s *Source) keyParams(n int) string {
	param := cmp.Or(s.keyParam, "?")
	return param + strings.Repeat(","+param, n-1)
}

func (s *Source) deleteQuery(n int) string {
	q := "DELETE FROM " + quote(s.cfg.Table) + " WHERE " + quote(s.cfg.Key) + " IN (" + s.keyParams(n) + ")"
	if s.cfg.Where != "" {
		q += " AND (" + s.cfg.Where + ")"
	}
	return q
}

// seek returns the cursor of the nth row after another cursor, whether or not
// it matches, or nil when fewer rows than that remain up to through. It reads
// only the columns that rows are walked by.
func (s *Source) seek(ctx context.Context, after, through any, n int) (any, error) {
	conds, args, err := s.between(after, through)
	if err != nil {
		return nil, err
	}
	q := "SELECT " + s.fields(s.order(""), false) + " FROM " + quote(s.cfg.Table)
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	found, err := s.query(ctx, q+" ORDER BY "+s.order("")+" LIMIT 1 OFFSET ?", append(args, n-1))
	if err != nil || found.Len() == 0 {
		return nil, err
	}
	return s.lastCursor(found)
}

// lastCursor returns the cursor of the last row in a chunk.
func (s *Source) lastCursor(c *core.Chunk) (any, error) {
	last := c.Rows[c.Len()-1]
	keyIdx, err := position(c, s.cfg.Key)
	if err != nil {
		return nil, err
	}
	if s.cfg.OrderBy == "" {
		return last[keyIdx], nil
	}
	orderIdx, err := position(c, s.cfg.OrderBy)
	if err != nil {
		return nil, err
	}
	return []any{last[orderIdx], last[keyIdx]}, nil
}

// generatedKey is the name that MySQL gives to a generated invisible primary
// key. It cannot be changed.
const generatedKey = "my_row_id"

// hidesKey reports whether a table without a listed my_row_id has a generated
// primary key after all. The server does not list it when
// show_gipk_in_create_table_and_information_schema is off.
func (s *Source) hidesKey(ctx context.Context) (bool, error) {
	err := s.selectNothing(ctx, generatedKey)
	if serverError(err, 1054) || err != nil && s.cfg.Purge {
		return false, nil
	}
	return err == nil, err
}

// checkGrants makes sure that the user may read the whole table. MySQL does not
// list the columns that a user has no rights to, so the archive would lack
// them. Asked for a column that does not exist, the server only says so if the
// user may read every column.
func (s *Source) checkGrants(ctx context.Context) error {
	err := s.selectNothing(ctx, "tp_archiver_no_such_column")
	if serverError(err, 1054) {
		return nil
	}
	if serverError(err, 1143) {
		return fmt.Errorf("some columns may be hidden from this user; grant it SELECT on the whole table, not on single columns: %w", err)
	}
	return err
}

func (s *Source) selectNothing(ctx context.Context, col string) error {
	rows, err := s.db.QueryContext(ctx, "SELECT "+quote(col)+" FROM "+quote(s.cfg.Table)+" LIMIT 0")
	if err != nil {
		return err
	}
	return rows.Close()
}

// serverError reports whether err is the MySQL error with this number. 1054 is
// an unknown column, and 1143 a column that the user may not read.
func serverError(err error, number uint16) bool {
	var myErr *mysql.MySQLError
	return errors.As(err, &myErr) && myErr.Number == number
}

// readRows reads one chunk with all columns of the table, and returns its
// estimated size. The table can change during a run, so it describes the table
// after reading, and reads again if the query was built for other columns.
// Describing it only before would miss a column that is added in between.
func (s *Source) readRows(ctx context.Context, cursor, through any, limit int) (*core.Chunk, int, error) {
	for {
		q, args, err := s.selectQuery(cursor, through, limit)
		if err != nil {
			return nil, 0, err
		}
		chunk, size, err := s.queryUpTo(ctx, q, args, s.cfg.MaxChunkBytes)
		if s.cfg.KeysOnly || err != nil && !serverError(err, 1054) || err == nil && chunk.Len() == 0 {
			return chunk, size, err
		}
		changed, listErr := s.refresh(ctx)
		if listErr != nil {
			return nil, 0, listErr
		}
		if changed {
			continue
		}
		if err == nil && !s.cfg.Purge && len(chunk.Columns) != len(s.columns) {
			return nil, 0, fmt.Errorf("read %d columns of a table that has %d, so the rows cannot be archived safely; were its columns changed just now?",
				len(chunk.Columns), len(s.columns))
		}
		if err == nil {
			s.setTypes(chunk)
		}
		return chunk, size, err
	}
}

// setTypes adds the types of the table's columns to those of a chunk.
func (s *Source) setTypes(chunk *core.Chunk) {
	for i, col := range chunk.Columns {
		if c, found := find(s.columns, col.Name); found {
			chunk.Columns[i].Type = c.sqlType
		}
	}
}

// ReadChunk implements core.Reader.
func (s *Source) ReadChunk(ctx context.Context, cursor any, limit int) (*core.Chunk, error) {
	if s.finished {
		return nil, nil
	}
	if cursor == nil {
		cursor = s.after
	}
	windowed := s.cfg.OrderBy == "" && s.cfg.ScanWindow > 0
	if windowed && s.windowEnd == nil {
		var err error
		if s.windowEnd, err = s.seek(ctx, cursor, s.through, s.cfg.ScanWindow); err != nil {
			return nil, err
		}
	}
	through := s.windowEnd
	if through == nil {
		through = s.through
	}
	maxBytes := s.cfg.MaxChunkBytes
	if fits := s.fits.Load(); maxBytes > 0 && fits > 0 {
		limit = int(min(int64(limit), fits))
	}
	chunk, size, err := s.readRows(ctx, cursor, through, limit)
	if err != nil {
		return nil, err
	}
	tooBig := maxBytes > 0 && size >= maxBytes
	if maxBytes > 0 && size > 0 {
		// Ask for fewer rows next time if they are this wide, with some margin,
		// because a read that is cut short costs a connection.
		s.fits.Store(max(1, int64(chunk.Len())*int64(maxBytes)/int64(size)*9/10))
	}

	keyIdx, err := position(chunk, s.cfg.Key)
	if err != nil {
		return nil, err
	}
	for _, row := range chunk.Rows {
		chunk.Keys = append(chunk.Keys, row[keyIdx])
	}

	full := chunk.Len() == limit || tooBig
	if s.windowEnd != nil && !full {
		// Everything up to the end of the window has been read.
		chunk.Cursor = s.windowEnd
		s.windowEnd = nil
		return chunk, nil
	}
	if chunk.Len() == 0 {
		return nil, nil
	}
	s.finished = s.through != nil && !full
	chunk.Cursor, err = s.lastCursor(chunk)
	return chunk, err
}

// position finds a column that rows are walked by, and checks that its values
// can be compared exactly.
func position(c *core.Chunk, name string) (int, error) {
	for i, col := range c.Columns {
		if !strings.EqualFold(col.Name, name) {
			continue
		}
		if col.Kind == core.KindBytes || col.Kind == core.KindFloat {
			return 0, fmt.Errorf("column %q is binary or floating point and cannot be used as key or order_by", name)
		}
		for _, row := range c.Rows {
			if row[i] == nil {
				return 0, fmt.Errorf("column %q contains NULL and cannot be used as key or order_by", name)
			}
		}
		return i, nil
	}
	return 0, fmt.Errorf("column %q not found", name)
}

// query reads a whole result. The select list must come from fields.
func (s *Source) query(ctx context.Context, q string, args []any) (*core.Chunk, error) {
	chunk, _, err := s.queryUpTo(ctx, q, args, 0)
	return chunk, err
}

// queryUpTo stops reading after the row that brings the values to maxBytes, if
// that is not zero. It returns their estimated size.
func (s *Source) queryUpTo(ctx context.Context, q string, args []any, maxBytes int) (*core.Chunk, int, error) {
	return s.queryOn(ctx, s.db, q, args, maxBytes)
}

// querier is a connection pool or a transaction.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (s *Source) queryOn(ctx context.Context, db querier, q string, args []any, maxBytes int) (*core.Chunk, int, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, 0, err
	}
	var changed sql.NullInt64 // the column that fields added
	if s.checked {
		types = types[:len(types)-1]
	}
	chunk := &core.Chunk{Columns: make([]core.Column, len(types))}
	cells, ptrs := make([]cell, len(types)), make([]any, len(types))
	for i, t := range types {
		kind := kindOf(t.DatabaseTypeName())
		chunk.Columns[i] = core.Column{Name: t.Name(), Kind: kind}
		cells[i].kind = kind
		ptrs[i] = &cells[i]
	}
	if s.checked {
		ptrs = append(ptrs, &changed)
	}
	size := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, 0, err
		}
		if err := s.checkText(changed); err != nil {
			return nil, 0, err
		}
		vals := make([]any, len(types))
		for i := range cells {
			vals[i] = cells[i].v
			size += sizeOf(vals[i])
		}
		chunk.Rows = append(chunk.Rows, vals)
		if maxBytes > 0 && size >= maxBytes {
			// Closing the rows would first receive all that are left, which can
			// be a lot. Cancelling drops the connection instead.
			cancel()
			return chunk, size, nil
		}
	}
	return chunk, size, rows.Err()
}

// kindOf maps the driver's type name to a portable kind. Decimals stay
// strings so that they keep their exact value.
func kindOf(dbType string) core.Kind {
	switch {
	case strings.Contains(dbType, "BLOB"), strings.Contains(dbType, "BINARY"),
		dbType == "BIT", dbType == "GEOMETRY", dbType == "VECTOR":
		return core.KindBytes
	case strings.HasPrefix(dbType, "UNSIGNED"):
		return core.KindUint
	case strings.HasSuffix(dbType, "INT"), dbType == "YEAR":
		return core.KindInt
	case dbType == "FLOAT", dbType == "DOUBLE":
		return core.KindFloat
	default:
		return core.KindString
	}
}

// cell receives one value from the driver. Converting it there, and not after
// a scan into an any, saves a copy of every text and binary value.
type cell struct {
	kind core.Kind
	v    any
}

// Scan implements sql.Scanner.
func (c *cell) Scan(src any) (err error) {
	c.v, err = convert(src, c.kind)
	return err
}

// sizeOf estimates how much memory a converted value takes.
func sizeOf(v any) int {
	const overhead = 32 // the interface and what it points to
	switch x := v.(type) {
	case string:
		return overhead + len(x)
	case []byte:
		return overhead + len(x)
	}
	return overhead
}

// convert turns a driver value into the Go type that kind promises. The driver
// reuses the memory of a []byte, so the result never refers to it.
func convert(v any, kind core.Kind) (any, error) {
	var text string
	switch x := v.(type) {
	case nil:
		return nil, nil
	case []byte:
		if kind == core.KindBytes {
			return append([]byte{}, x...), nil
		}
		text = string(x)
	case string:
		text = x
	case int64:
		if kind == core.KindInt {
			return v, nil
		}
		text = strconv.FormatInt(x, 10)
	case uint64:
		if kind == core.KindUint {
			return v, nil
		}
		text = strconv.FormatUint(x, 10)
	case float32:
		text = strconv.FormatFloat(float64(x), 'g', -1, 32)
	case float64:
		if kind == core.KindFloat {
			return v, nil
		}
		text = strconv.FormatFloat(x, 'g', -1, 64)
	case time.Time:
		text = x.Format("2006-01-02 15:04:05.999999")
	default:
		return nil, fmt.Errorf("unexpected value of type %T", v)
	}
	switch kind {
	case core.KindInt:
		return strconv.ParseInt(text, 10, 64)
	case core.KindUint:
		return strconv.ParseUint(text, 10, 64)
	case core.KindFloat:
		return strconv.ParseFloat(text, 64)
	case core.KindBytes:
		return []byte(text), nil
	}
	if !utf8.ValidString(text) {
		return nil, errors.New("the stored text is not valid UTF-8, so it cannot be archived unchanged")
	}
	return text, nil
}

// DeleteChunk implements core.Source. It re-applies the where condition, so a
// row that stopped matching since it was read is left alone. So is one that
// another row refers to by now. Deadlocks and lock timeouts are retried: the
// statement, or the whole transaction if it is one, has been rolled back.
func (s *Source) DeleteChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	if len(c.Keys) == 0 {
		return 0, nil
	}
	stop := func() {}
	if s.loadAhead && spreadOut(c.Keys) {
		stop = s.startLoading(ctx, c.Keys)
		defer stop()
	}
	del := func(ctx context.Context, keys []any) (int64, error) { return s.deleteKeys(ctx, keys, stop) }
	if len(s.references) > 0 {
		// This one does not stop the load itself. It keeps its connection until it
		// commits, and waiting before that would hold its locks for longer.
		del = s.deleteUnreferenced
	}
	for attempt := 1; ; attempt++ {
		n, err := del(ctx, c.Keys)
		// The third is MariaDB's: a row changed after the transaction began.
		retryable := serverError(err, 1213) || serverError(err, 1205) || serverError(err, 1020)
		if !retryable || attempt == 5 {
			return n, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

// deleteKeys deletes rows in one statement. It calls stop, which ends the
// loading of rows, when that has run.
func (s *Source) deleteKeys(ctx context.Context, keys []any, stop func()) (int64, error) {
	res, err := s.db.ExecContext(ctx, s.deleteQuery(len(keys)), keys...)
	if err != nil {
		return 0, err
	}
	// The delete has given its connection back, so the load may be using it by
	// now. RowsAffected would then wait for that without a limit.
	stop()
	return res.RowsAffected()
}

// Lag implements core.Source.
func (s *Source) Lag(ctx context.Context) (time.Duration, error) {
	if s.replica == nil {
		return 0, nil
	}
	rows, err := s.replica.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		// Servers older than MySQL 8.0.22 only know the previous spelling.
		if rows, err = s.replica.QueryContext(ctx, "SHOW SLAVE STATUS"); err != nil {
			return 0, err
		}
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	if !rows.Next() {
		return 0, errors.Join(errors.New("server is not a replica"), rows.Err())
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return 0, err
	}
	for i, col := range cols {
		if col != "Seconds_Behind_Source" && col != "Seconds_Behind_Master" {
			continue
		}
		if !vals[i].Valid {
			return 0, errors.New("replication is not running on the replica")
		}
		secs, err := strconv.ParseInt(vals[i].String, 10, 64)
		return time.Duration(secs) * time.Second, err
	}
	return 0, errors.New("replica status has no lag column")
}

// Close implements core.Source.
func (s *Source) Close() error {
	var err error
	if s.replica != nil {
		err = s.replica.Close()
	}
	return errors.Join(err, s.db.Close())
}

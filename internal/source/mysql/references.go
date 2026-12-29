package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// reference is a foreign key through which rows of a child table refer to rows
// of the source table. A row that is referred to must stay: the server would
// delete or change the child rows with it, or refuse to delete it.
type reference struct {
	schema, table string // the child table
	name          string // unique in the schema
	columns       []string
	parents       []string // the columns of the source table, in the same order
	// skipOwn says that a row may be deleted if only it refers to itself. The
	// server refuses that for RESTRICT and NO ACTION.
	skipOwn bool
}

func (r reference) child() string { return tableName{r.schema, r.table}.String() }

func (r reference) String() string {
	return fmt.Sprintf("%s.%s (%s) -> (%s)", r.schema, r.table, strings.Join(r.columns, ", "), strings.Join(r.parents, ", "))
}

const orIgnore = "or set source.foreign_keys to ignore, which can delete or change the rows of other tables"

// prepareReferences finds the foreign keys that refer to the table, and stops
// the job unless it is sure to know them all and to be able to honour them.
func (s *Source) prepareReferences(ctx context.Context) error {
	refs, err := s.findReferences(ctx)
	if err != nil || len(refs) == 0 {
		return err
	}
	s.references = refs
	if err := s.prepareLocks(ctx); err != nil {
		return err
	}
	// Running the queries for no key at all finds out now, before a chunk is
	// archived, if the user lacks a right that they need.
	tx, err := s.beginDelete(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := s.unreferenced(ctx, tx, []any{nil}); err != nil {
		return fmt.Errorf("cannot check foreign keys that refer to table %q: %w", s.cfg.Table, err)
	}
	names := make([]string, len(refs))
	for i, r := range refs {
		names[i] = r.String()
	}
	cmp.Or(s.cfg.Logger, slog.Default()).Info("rows that other rows refer to will be kept", "table", s.cfg.Table, "foreign_keys", names)
	return nil
}

// findReferences returns all foreign keys that refer to the table. The views of
// the SQL standard hide those of tables that the user has no rights to, although
// a delete still acts on them. So InnoDB's own list, which is always complete,
// says which tables have some, and how many columns those have.
func (s *Source) findReferences(ctx context.Context) ([]reference, error) {
	parent, fold, err := s.locate(ctx)
	if err != nil {
		return nil, err
	}
	children, err := s.listChildren(ctx, parent, fold)
	if err != nil || len(children) == 0 {
		return nil, err
	}
	refs, err := s.describeChildren(ctx, parent, children, fold)
	if err != nil {
		return nil, err
	}
	types, err := s.columnTypes(ctx, parent, fold)
	if err != nil {
		return nil, err
	}
	for _, r := range refs {
		if err := s.checkChild(ctx, r, types, fold); err != nil {
			return nil, err
		}
	}
	return refs, nil
}

type tableName struct{ schema, table string }

func (t tableName) String() string { return quote(t.schema) + "." + quote(t.table) }

// is reports whether both are the same table. Comparing the names in a query is
// not enough: information_schema can ignore case and accents where the names of
// tables do not.
func (t tableName) is(other tableName, fold bool) bool {
	return sameName(t.schema, other.schema, fold) && sameName(t.table, other.table, fold)
}

// locate returns the name of the table as the server stores it, and whether the
// server ignores the case of table names.
func (s *Source) locate(ctx context.Context) (parent tableName, fold bool, err error) {
	var lowerCase int
	if err := s.db.QueryRowContext(ctx, "SELECT @@lower_case_table_names").Scan(&lowerCase); err != nil {
		return parent, false, err
	}
	fold = lowerCase != 0
	rows, err := s.db.QueryContext(ctx, `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ENGINE
		FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, s.cfg.Table)
	if err != nil {
		return parent, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var t tableName
		var kind string
		var engine sql.NullString
		if err := rows.Scan(&t.schema, &t.table, &kind, &engine); err != nil {
			return parent, false, err
		}
		// The server may compare without regard to case or accents here.
		if !sameName(t.table, s.cfg.Table, fold) {
			continue
		}
		if kind == "VIEW" {
			return parent, false, fmt.Errorf("%q is a view, so it is not known which foreign keys refer to its rows; use the table behind it as source.table, %s", s.cfg.Table, orIgnore)
		}
		if strings.EqualFold(engine.String, "ndbcluster") {
			return parent, false, fmt.Errorf("the foreign keys that refer to table %q cannot be listed, because its engine is %s; set source.foreign_keys to ignore if there are none", s.cfg.Table, engine.String)
		}
		return t, fold, rows.Err()
	}
	return parent, false, errors.Join(fmt.Errorf("table %q is not listed in information_schema.TABLES, so the foreign keys that refer to it cannot be found", s.cfg.Table), rows.Err())
}

// child is a table with foreign keys to the source table, as InnoDB lists it.
type child struct {
	name string // schema/table, as decoded by decodeName
	// exact says that name is certain, and has no other slash.
	exact   bool
	columns int // how many its foreign keys have together
	// similar says that they may refer to a table with a similar name instead.
	similar bool
	// restricts says that at least one of them has neither CASCADE nor SET NULL.
	restricts bool
}

// maxListed is the length at which MySQL 5.7 and MariaDB cut the names in their
// list. They write other letters than A to Z as three or five characters.
const maxListed = 193

// listChildren finds the child tables in InnoDB's own list of foreign keys, which
// has the ones that this user could not see otherwise. It needs the PROCESS
// privilege.
func (s *Source) listChildren(ctx context.Context, parent tableName, fold bool) ([]*child, error) {
	encoded := false // MySQL 8 lists names as they are
	listed, err := s.innodbKeys(ctx, "INNODB_FOREIGN")
	if serverError(err, 1109) { // unknown table
		encoded = true
		listed, err = s.innodbKeys(ctx, "INNODB_SYS_FOREIGN")
	}
	if serverError(err, 1227) {
		return nil, fmt.Errorf("this user cannot see all foreign keys, and deleting a row that other rows refer to could delete those too; run GRANT PROCESS ON *.* TO the user in the DSN, %s: %w", orIgnore, err)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot list the foreign keys that refer to table %q; if there are none, set source.foreign_keys to ignore: %w", s.cfg.Table, err)
	}
	var children []*child
	for _, k := range listed {
		if encoded && len(k.to) >= maxListed {
			return nil, fmt.Errorf("a foreign key refers to a table whose name is too long to be listed in full, %q; set source.foreign_keys to ignore if no foreign key refers to %q", k.to, s.cfg.Table)
		}
		name, to, exact, sure := k.from, k.to, true, true
		if encoded {
			name, exact = decodeName(k.from)
			to, sure = decodeName(k.to)
		}
		if !sameName(to, parent.schema+"/"+parent.table, fold) {
			continue
		}
		i := slices.IndexFunc(children, func(c *child) bool { return c.name == name })
		if i < 0 {
			i, children = len(children), append(children, &child{name: name, exact: exact && strings.Count(name, "/") == 1})
		}
		children[i].columns += k.columns
		children[i].similar = children[i].similar || !sure
		// Bit 0 is ON DELETE CASCADE and bit 1 ON DELETE SET NULL.
		children[i].restricts = children[i].restricts || k.action&3 == 0
	}
	return children, nil
}

// innodbKey is one row of InnoDB's list.
type innodbKey struct {
	from, to string // the tables
	columns  int
	action   int
}

func (s *Source) innodbKeys(ctx context.Context, view string) ([]innodbKey, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT FOR_NAME, REF_NAME, N_COLS, TYPE FROM information_schema."+view)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []innodbKey
	for rows.Next() {
		var k innodbKey
		if err := rows.Scan(&k.from, &k.to, &k.columns, &k.action); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

// anyLetter stands for a letter that decodeName does not know.
const anyLetter = '\uFFFD'

// decodeName reads a name in the form in which the server writes file names:
// letters, digits and _ are kept, and others are @ and four hexadecimal digits.
// Accented, Greek, Cyrillic and similar letters have codes of two characters,
// which are not known here. They become anyLetter, and exact is false.
//
// A name with other characters is a file that was never renamed to this form.
// The server calls such a table #mysql50# and the name of the file.
func decodeName(raw string) (name string, exact bool) {
	exact = true
	parts := strings.Split(raw, "/")
	for i, part := range parts {
		if strings.ContainsFunc(part, func(r rune) bool {
			return r != '@' && r != '_' && (r < '0' || r > '9') && (r < 'A' || r > 'Z') && (r < 'a' || r > 'z')
		}) {
			parts[i] = "#mysql50#" + part
			continue
		}
		var out strings.Builder
		for part != "" {
			var code uint16
			switch {
			case part[0] != '@':
				out.WriteByte(part[0])
				part = part[1:]
			case len(part) >= 5 && isHex(part[1:5]):
				fmt.Sscanf(part[1:5], "%x", &code)
				out.WriteRune(rune(code))
				part = part[5:]
			default:
				out.WriteRune(anyLetter)
				part = part[min(3, len(part)):]
				exact = false
			}
		}
		parts[i] = out.String()
	}
	return strings.Join(parts, "/"), exact
}

func isHex(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return !strings.ContainsRune("0123456789abcdef", r) })
}

// sameName compares a listed name with a real one. Where the list has
// anyLetter, every letter outside ASCII counts as the same.
func sameName(listed, name string, fold bool) bool {
	l, n := []rune(listed), []rune(name)
	return slices.EqualFunc(l, n, func(a, b rune) bool {
		return a == b || a == anyLetter && b > 127 || fold && strings.EqualFold(string(a), string(b))
	})
}

// describeChildren finds the columns of the foreign keys of the child tables. The
// user can only see them with rights to those tables, so it is an error if there
// are fewer columns than InnoDB lists.
func (s *Source) describeChildren(ctx context.Context, parent tableName, children []*child, fold bool) ([]reference, error) {
	var refs []reference
	var inexact []string
	listed := 0
	for _, c := range children {
		schema, table, _ := strings.Cut(c.name, "/")
		candidates := []tableName{{schema, table}}
		if !c.exact {
			inexact = append(inexact, fmt.Sprintf("%q", c.name))
			var err error
			if candidates, err = s.tablesLike(ctx, c.name, fold); err != nil {
				return nil, err
			}
		}
		found, err := s.keysOf(ctx, candidates, parent, fold)
		if err != nil {
			return nil, err
		}
		if n := countColumns(found); n < c.columns {
			name := fmt.Sprintf("the table that InnoDB lists as %q", c.name)
			if len(candidates) == 1 {
				name = candidates[0].String()
			}
			return nil, s.hiddenError(name, n, c.columns, c.similar)
		}
		for _, r := range found {
			// The names of several children can stand for the same table.
			i := slices.IndexFunc(refs, func(o reference) bool { return o.child() == r.child() && o.name == r.name })
			if i < 0 {
				r.skipOwn = r.schema == parent.schema && r.table == parent.table
				i, refs = len(refs), append(refs, r)
			}
			refs[i].skipOwn = refs[i].skipOwn && !c.restricts
		}
		listed += c.columns
	}
	// Such a table can hide one that the user cannot see. But InnoDB lists every
	// foreign key once, so the totals are only equal if all of them are visible.
	if visible := countColumns(refs); visible < listed {
		return nil, s.hiddenError("all tables that InnoDB lists as "+strings.Join(inexact, " or "), visible, listed,
			slices.ContainsFunc(children, func(c *child) bool { return c.similar }))
	}
	return refs, nil
}

func countColumns(refs []reference) (n int) {
	for _, r := range refs {
		n += len(r.columns)
	}
	return n
}

// hiddenError says that the user cannot see all foreign keys of child. similar
// says that those may refer to a table with a similar name instead.
func (s *Source) hiddenError(child string, visible, listed int, similar bool) error {
	err := fmt.Errorf("this user can see %d of the %d columns of its foreign keys", visible, listed)
	if similar {
		err = fmt.Errorf("%w; they may also refer to a table whose name differs from %q only in letters outside A to Z, which this server does not list exactly", err, s.cfg.Table)
	}
	return s.childError(child, err)
}

// tablesLike returns the tables that a listed name can stand for. It asks for
// nothing but names, for which the server does not have to open any table.
func (s *Source) tablesLike(ctx context.Context, listed string, fold bool) ([]tableName, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []tableName
	for rows.Next() {
		var t tableName
		if err := rows.Scan(&t.schema, &t.table); err != nil {
			return nil, err
		}
		if sameName(listed, t.schema+"/"+t.table, fold) {
			found = append(found, t)
		}
	}
	return found, rows.Err()
}

// keysOf returns the foreign keys from some tables to the parent that the user has
// the rights to see.
func (s *Source) keysOf(ctx context.Context, children []tableName, parent tableName, fold bool) ([]reference, error) {
	var all []reference
	for _, child := range children {
		refs, err := s.visibleKeys(ctx, child, parent, fold)
		if err != nil {
			return nil, err
		}
		all = append(all, refs...)
	}
	return all, nil
}

func (s *Source) visibleKeys(ctx context.Context, child, parent tableName, fold bool) ([]reference, error) {
	// Without the first two conditions, MySQL 5.7 and MariaDB would open every
	// table on the server.
	rows, err := s.db.QueryContext(ctx, `SELECT TABLE_SCHEMA, TABLE_NAME, REFERENCED_TABLE_SCHEMA, REFERENCED_TABLE_NAME,
			CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_COLUMN_NAME
		FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND REFERENCED_TABLE_SCHEMA = ? AND REFERENCED_TABLE_NAME = ?
		ORDER BY TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, ORDINAL_POSITION`, child.schema, child.table, parent.schema, parent.table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refs []reference
	for rows.Next() {
		var from, to tableName
		var name, column, parentColumn string
		if err := rows.Scan(&from.schema, &from.table, &to.schema, &to.table, &name, &column, &parentColumn); err != nil {
			return nil, err
		}
		if !from.is(child, fold) || !to.is(parent, fold) {
			continue
		}
		if n := len(refs); n == 0 || refs[n-1].name != name {
			refs = append(refs, reference{schema: from.schema, table: from.table, name: name})
		}
		r := &refs[len(refs)-1]
		r.columns, r.parents = append(r.columns, column), append(r.parents, parentColumn)
	}
	return refs, rows.Err()
}

func (s *Source) childError(child string, err error) error {
	return fmt.Errorf("rows of another table can refer to rows of %q through a foreign key, but this user cannot read them to check; run GRANT SELECT ON %s TO the user in the DSN, %s: %w",
		s.cfg.Table, child, orIgnore, err)
}

// checkChild makes sure that the columns of a foreign key can be read, and that
// comparing them finds the same rows as the server does when it deletes.
func (s *Source) checkChild(ctx context.Context, r reference, parents tableTypes, fold bool) error {
	cols := make([]string, len(r.columns))
	for i, c := range r.columns {
		cols[i] = quote(c)
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+strings.Join(cols, ", ")+" FROM "+r.child()+" LIMIT 0 LOCK IN SHARE MODE")
	if err == nil {
		err = rows.Close()
	}
	if err != nil {
		return s.childError(r.child(), err)
	}
	children, err := s.columnTypes(ctx, tableName{r.schema, r.table}, fold)
	if err != nil {
		return err
	}
	for i := range r.columns {
		child, err := children.of(r.columns[i])
		if err != nil {
			return err
		}
		parent, err := parents.of(r.parents[i])
		if err != nil {
			return err
		}
		if child != parent {
			return fmt.Errorf("foreign key %s: the columns %q (%s) and %q (%s) must have the same type, character set and collation, because the server compares them differently otherwise; change one of them, %s",
				r, r.columns[i], child, r.parents[i], parent, orIgnore)
		}
	}
	return nil
}

// tableTypes describes the columns of a table by what matters when values of two
// of them are compared. The names are in lower case. Columns that the user has no
// right to are missing.
type tableTypes struct {
	tableName
	types map[string]string
}

func (t tableTypes) of(column string) (string, error) {
	kind := t.types[strings.ToLower(column)]
	if kind == "" {
		return "", fmt.Errorf("this user cannot read the column %q, which a foreign key uses, so it is not known which rows are referred to; run GRANT SELECT ON %s TO the user in the DSN, %s", column, t, orIgnore)
	}
	return kind, nil
}

func (s *Source) columnTypes(ctx context.Context, t tableName, fold bool) (tableTypes, error) {
	types := tableTypes{t, map[string]string{}}
	rows, err := s.db.QueryContext(ctx, `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, COLLATION_NAME
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`, t.schema, t.table)
	if err != nil {
		return types, err
	}
	defer rows.Close()
	for rows.Next() {
		var of tableName
		var name, dataType, columnType string
		var collation sql.NullString
		if err := rows.Scan(&of.schema, &of.table, &name, &dataType, &columnType, &collation); err != nil {
			return types, err
		}
		if of.is(t, fold) {
			types.types[strings.ToLower(name)] = comparedAs(dataType, columnType, collation.String)
		}
	}
	return types, rows.Err()
}

// comparedAs returns the same text for two columns only if a foreign key and a
// query agree on which of their values are equal.
func comparedAs(dataType, columnType, collation string) string {
	t := strings.ToLower(dataType)
	switch t {
	case "enum", "set", "decimal", "datetime", "time", "timestamp":
		// A foreign key compares the stored bytes: member numbers instead of
		// names, and digits without the place of the decimal point.
		t = columnType
	case "varbinary":
		t = "binary" // the length does not matter
	case "varchar":
		// The server ignores the spaces that fill up a CHAR. A query only does
		// so if the collation ignores spaces at the end.
		if !strings.Contains(collation, "_0900_") && !strings.Contains(collation, "nopad") {
			t = "char"
		}
	default:
		if strings.Contains(strings.ToLower(columnType), "unsigned") {
			t += " unsigned"
		}
	}
	return strings.TrimSpace(t + " " + collation)
}

// notReferred builds the condition that no other row refers to a row. The lock
// is added to the reads of the child tables.
//
// A subquery that returns a value is run for each row, with the index that every
// foreign key has. MySQL 8 and MariaDB can turn NOT EXISTS into something that
// reads the whole child table for every chunk.
func (s *Source) notReferred(lock string) string {
	table := quote(s.cfg.Table)
	// The alias differs from the name of the table, whatever that is.
	alias := quote(s.cfg.Table + "_")
	conds := make([]string, len(s.references))
	for i, r := range s.references {
		var on []string
		for j := range r.columns {
			on = append(on, alias+"."+quote(r.columns[j])+" = "+table+"."+quote(r.parents[j]))
		}
		if r.skipOwn {
			on = append(on, alias+"."+quote(s.cfg.Key)+" <> "+table+"."+quote(s.cfg.Key))
		}
		conds[i] = "(SELECT 1 FROM " + r.child() + " AS " + alias + " WHERE " + strings.Join(on, " AND ") + " LIMIT 1" + lock + ") IS NULL"
	}
	return strings.Join(conds, " AND ")
}

// parentLock is an index of the source table in which the server may lock the
// row that a new child row refers to.
type parentLock struct {
	index   string
	columns []string // those that the foreign key refers to
}

// prepareLocks finds out what has to be locked so that rows cannot gain
// children. A new child row locks its parent only in the index that the foreign
// key uses, and only the first row with the value if that index is not unique.
// A lock on the rows that are to be deleted would not stop it otherwise. A row
// with an equal value cannot be added either, see beginDelete.
func (s *Source) prepareLocks(ctx context.Context) error {
	indexes, err := s.indexes(ctx)
	if err != nil {
		return err
	}
	for _, ix := range indexes {
		if ix.unique && !ix.hidden && len(ix.columns) == 1 && strings.EqualFold(ix.columns[0], s.cfg.Key) {
			// Otherwise the server may read all of another index, and lock it.
			s.keyIndex = " FORCE INDEX (" + quote(ix.name) + ")"
			break
		}
	}
	gaps := false
	for _, r := range s.references {
		found := false
		for _, ix := range indexes {
			// The server does not say which index a foreign key uses.
			if !ix.btree || !strings.EqualFold(ix.columns[0], r.parents[0]) {
				continue
			}
			found = true
			unique := ix.unique && containsAll(r.parents, ix.columns)
			if ix.name == "PRIMARY" && unique {
				continue // locking a row always locks it in here
			}
			gaps = gaps || !unique // several rows can have the value
			if ix.hidden {
				return fmt.Errorf("foreign key %s may use the index %q, which is invisible or ignored, so rows cannot be locked in it; make the index visible, %s", r, ix.name, orIgnore)
			}
			lock := parentLock{ix.name, r.parents}
			if !slices.ContainsFunc(s.parentLocks, func(l parentLock) bool {
				return l.index == lock.index && slices.Equal(l.columns, lock.columns)
			}) {
				s.parentLocks = append(s.parentLocks, lock)
			}
		}
		if !found {
			return fmt.Errorf("foreign key %s: the index that it uses in table %q is not listed, so rows cannot be locked in it", r, s.cfg.Table)
		}
	}
	if !gaps {
		return nil
	}
	return s.checkGapLocks(ctx)
}

// checkGapLocks refuses a setting of MySQL 5.7 with which the locks that
// beginDelete needs do not exist at any isolation level.
func (s *Source) checkGapLocks(ctx context.Context) error {
	var off bool
	err := s.db.QueryRowContext(ctx, "SELECT @@innodb_locks_unsafe_for_binlog").Scan(&off)
	if serverError(err, 1193) { // unknown variable
		return nil
	}
	if err == nil && off {
		err = fmt.Errorf("a foreign key refers to columns of table %q that can have equal values in several rows, and innodb_locks_unsafe_for_binlog is on, so rows that start to refer to it could be missed; remove the setting from the server's configuration, %s", s.cfg.Table, orIgnore)
	}
	return err
}

func containsAll(all, some []string) bool {
	return !slices.ContainsFunc(some, func(name string) bool {
		return !slices.ContainsFunc(all, func(a string) bool { return strings.EqualFold(a, name) })
	})
}

type index struct {
	name    string
	columns []string // an expression is ""
	unique  bool
	btree   bool // not a full-text, spatial or other special index
	hidden  bool // the server refuses to use it in a query
}

func (s *Source) indexes(ctx context.Context) ([]index, error) {
	rows, err := s.db.QueryContext(ctx, "SHOW INDEX FROM "+quote(s.cfg.Table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var name, column, kind, visible, ignored sql.NullString
	var nonUnique int
	dest := make([]any, len(names))
	for i, n := range names {
		switch n {
		case "Key_name":
			dest[i] = &name
		case "Column_name":
			dest[i] = &column
		case "Non_unique":
			dest[i] = &nonUnique
		case "Index_type":
			dest[i] = &kind
		case "Visible": // MySQL
			dest[i] = &visible
		case "Ignored": // MariaDB
			dest[i] = &ignored
		default:
			dest[i] = new(sql.RawBytes)
		}
	}
	var all []index
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		if len(all) == 0 || all[len(all)-1].name != name.String {
			all = append(all, index{name: name.String, unique: nonUnique == 0, btree: kind.String == "BTREE",
				hidden: visible.String == "NO" || ignored.String == "YES"})
		}
		ix := &all[len(all)-1]
		ix.columns = append(ix.columns, column.String)
	}
	return all, rows.Err()
}

// beginDelete starts a transaction in which locks also cover the gaps between
// index entries, whatever isolation level the DSN sets. Without those, a parent
// with an equal value could be added while the rows are locked. A new child would
// lock that one, which is not deleted, and the server would then delete the child.
func (s *Source) beginDelete(ctx context.Context) (*sql.Tx, error) {
	return s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
}

// lockQueries builds the reads that lock n rows, so that no row can start to
// refer to them until the transaction ends.
func (s *Source) lockQueries(n int) []string {
	table := quote(s.cfg.Table)
	in := quote(s.cfg.Key) + " IN (" + s.keyParams(n) + ") FOR UPDATE"
	qs := []string{"SELECT COUNT(*) FROM " + table + s.keyIndex + " WHERE " + in}
	for _, l := range s.parentLocks {
		on := make([]string, len(l.columns))
		for i, c := range l.columns {
			on[i] = "b." + quote(c) + " = a." + quote(c)
		}
		qs = append(qs, "SELECT COUNT(*) FROM "+table+" AS a"+s.keyIndex+" STRAIGHT_JOIN "+table+" AS b FORCE INDEX ("+quote(l.index)+
			") ON "+strings.Join(on, " AND ")+" WHERE a."+in)
	}
	return qs
}

// unreferencedQuery builds a read of the keys, among n, whose rows still match
// and have no children. All its reads lock, because others could see the
// tables as they were before the parents were locked.
func (s *Source) unreferencedQuery(n int) string {
	q := "SELECT " + quote(s.cfg.Key) + " FROM " + quote(s.cfg.Table) + s.keyIndex +
		" WHERE " + quote(s.cfg.Key) + " IN (" + s.keyParams(n) + ")"
	if s.cfg.Where != "" {
		q += " AND (" + s.cfg.Where + ")"
	}
	return q + " AND " + s.notReferred(" LOCK IN SHARE MODE") + " FOR UPDATE"
}

// unreferenced locks the rows with these keys and returns the keys of those
// that may be deleted in the same transaction.
func (s *Source) unreferenced(ctx context.Context, tx *sql.Tx, keys []any) ([]any, error) {
	for _, q := range s.lockQueries(len(keys)) {
		var n int64
		if err := tx.QueryRowContext(ctx, q, keys...).Scan(&n); err != nil {
			return nil, err
		}
	}
	rows, err := tx.QueryContext(ctx, s.unreferencedQuery(len(keys)), keys...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	key := cell{kind: kindOf(types[0].DatabaseTypeName())}
	found := map[any]bool{}
	for rows.Next() {
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		if _, binary := key.v.([]byte); binary {
			return nil, fmt.Errorf("column %q was changed while the job runs; start the job again", s.cfg.Key)
		}
		found[key.v] = true
	}
	// A key that was changed since it was read, if only in case, is left out.
	var free []any
	for _, k := range keys {
		if found[k] {
			free = append(free, k)
		}
	}
	return free, rows.Err()
}

// deleteUnreferenced deletes the rows that no other row refers to. The rows are
// read without locks before, so they can have gained children since.
func (s *Source) deleteUnreferenced(ctx context.Context, keys []any) (int64, error) {
	tx, err := s.beginDelete(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	free, err := s.unreferenced(ctx, tx, keys)
	if err != nil || len(free) == 0 {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, s.deleteQuery(len(free)), free...)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return n, tx.Commit()
}

package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// column is what the source needs to know about a column of the table to keep
// its values exact.
type column struct {
	name string
	// param stands for a value of the column in a condition.
	param string
	// charset is the character set of a text column, if text in it may not
	// survive the conversion to Unicode. Otherwise it is empty.
	charset string
	// invisible says that SELECT * leaves the column out.
	invisible bool
	// sqlType is the type in the words of the server.
	sqlType string
	// generated says that the server computes the column, so that nothing can be
	// inserted into it.
	generated bool
}

// lossless lists the character sets in which every stored text has its own
// Unicode text. Tables that use only these are read without any checks.
var lossless = map[string]bool{
	"utf8mb4": true, "utf8mb3": true, "utf8": true,
	"ucs2": true, "utf16": true, "utf16le": true, "utf32": true,
	"latin1": true, // the server maps all 256 bytes
	"binary": true,
}

// generatedRE matches how servers mark a generated column. MariaDB before 10.2
// says only VIRTUAL or PERSISTENT. MySQL says DEFAULT_GENERATED about a column
// that only has an expression as its default.
var generatedRE = regexp.MustCompile(`(?i)\b(VIRTUAL|STORED|PERSISTENT)\b`)

func newColumn(name, sqlType, collation string) (column, error) {
	c := column{name: name, param: "?"}
	if strings.HasPrefix(strings.ToLower(sqlType), "decimal") {
		// Parameters are sent as text, and some servers compare text with a
		// DECIMAL as floating point, so that neighbouring keys are equal. 65
		// digits are the maximum, so with the column's scale every value fits.
		var precision, scale int
		if _, err := fmt.Sscanf(strings.ToLower(sqlType), "decimal(%d,%d)", &precision, &scale); err != nil {
			return c, fmt.Errorf("column %q has unknown type %q", name, sqlType)
		}
		c.param = fmt.Sprintf("CAST(? AS DECIMAL(65,%d))", scale)
	}
	charset, _, _ := strings.Cut(collation, "_")
	if charset != "" && !lossless[charset] {
		c.charset = charset
		// Convert the value and never the column, which would make different
		// keys equal. With the column's own collation the index still works.
		c.param = "CONVERT(? USING " + charset + ") COLLATE " + collation
	}
	return c, nil
}

// changed builds a condition that is true when the text in the column does not
// survive the conversion to Unicode.
//
// A column that rows are walked by must convert back to the same bytes, because
// its values are sent back to find the rows. For other columns it is enough
// that no character is lost. The server replaces most of those by question
// marks, so there are more of them after the conversion. In all character sets
// that are checked, the byte 0x3F is always a question mark. A few codes become
// U+FFFD instead, which is EF BF BD in UTF-8.
//
// If the server cannot tell, which it reports as NULL, the text counts as
// changed.
func (c column) changed(walked bool) string {
	stored := "CAST(" + quote(c.name) + " AS BINARY)"
	unicode := "CONVERT(" + quote(c.name) + " USING utf8mb4)"
	utf8 := "CAST(" + unicode + " AS BINARY)"
	differs := "CAST(CONVERT(" + unicode + " USING " + c.charset + ") AS BINARY) <> " + stored
	if !walked {
		// Doubling the marks counts them. Removing them would need '', which
		// means NULL in some SQL modes of MariaDB.
		marks := func(text string) string {
			return "LENGTH(REPLACE(" + text + ", 0x3F, 0x3F3F)) - LENGTH(" + text + ")"
		}
		differs = marks(stored) + " <> " + marks(utf8)
	}
	return "COALESCE(" + differs + " OR LOCATE(0xEFBFBD, " + utf8 + ") > 0, " + quote(c.name) + " IS NOT NULL)"
}

// sortsByNumber reports whether the server sorts a column of this type by member
// number, but compares it with text by alphabet. A walk by such a column would
// skip rows. Comparing by number instead would be correct, but MySQL and MariaDB
// then read the whole index for every chunk.
func sortsByNumber(sqlType string) bool {
	t := strings.ToLower(sqlType)
	return strings.HasPrefix(t, "enum(") || strings.HasPrefix(t, "set(")
}

// refresh describes the table and reports whether its columns are other ones
// than the last time. A column can also be missing because the server hides it
// from this user or session, so a list that differs is only used after checks
// for that.
func (s *Source) refresh(ctx context.Context) (changed bool, err error) {
	cols, err := s.describe(ctx)
	if err != nil {
		return false, fmt.Errorf("describe table: %w", err)
	}
	if slices.Equal(cols, s.columns) {
		return false, nil
	}
	if !s.cfg.Purge {
		if err := s.checkGrants(ctx); err != nil {
			return false, err
		}
	}
	if _, listed := find(cols, generatedKey); !listed {
		hidden, err := s.hidesKey(ctx)
		if err != nil {
			return false, err
		}
		if hidden {
			cols = append([]column{{name: generatedKey, param: "?", invisible: true}}, cols...)
		}
	}
	if slices.Equal(cols, s.columns) {
		return false, nil
	}
	for _, old := range s.columns {
		// Deletes and saved positions depend on the type, and with another one
		// they could select other rows.
		now, found := find(cols, old.name)
		if s.walkedBy(old.name) && (!found || now.param != old.param || now.charset != old.charset) {
			return false, fmt.Errorf("column %q was changed while the job runs; start the job again", old.name)
		}
	}
	s.columns = cols
	s.checked = slices.ContainsFunc(cols, func(c column) bool { return c.charset != "" })
	return true, nil
}

// describe reads the columns of the table. MariaDB's implicit row_start and
// row_end are not among them. They stay in the table's history when the row is
// deleted.
func (s *Source) describe(ctx context.Context) ([]column, error) {
	rows, err := s.db.QueryContext(ctx, "SHOW FULL COLUMNS FROM "+quote(s.cfg.Table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var name, sqlType, extra string
	var collation sql.NullString
	dest := make([]any, len(names))
	for i, n := range names {
		switch n {
		case "Field":
			dest[i] = &name
		case "Type":
			dest[i] = &sqlType
		case "Collation":
			dest[i] = &collation
		case "Extra":
			dest[i] = &extra
		default:
			dest[i] = new(sql.RawBytes)
		}
	}
	var cols []column
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		if s.walkedBy(name) && sortsByNumber(sqlType) {
			return nil, fmt.Errorf("column %q is an ENUM or SET and cannot be used as key or order_by, because rows would be left out", name)
		}
		c, err := newColumn(name, sqlType, collation.String)
		if err != nil {
			return nil, err
		}
		c.invisible = strings.Contains(strings.ToUpper(extra), "INVISIBLE")
		c.sqlType = strings.ToLower(sqlType)
		c.generated = generatedRE.MatchString(extra)
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

func find(cols []column, name string) (c column, found bool) {
	i := slices.IndexFunc(cols, func(c column) bool { return strings.EqualFold(c.name, name) })
	if i < 0 {
		return column{}, false
	}
	return cols[i], true
}

// walkedBy reports whether rows are walked by the named column.
func (s *Source) walkedBy(name string) bool {
	return strings.EqualFold(name, s.cfg.Key) || strings.EqualFold(name, s.cfg.OrderBy)
}

// param returns what stands for a value of the named column in a condition.
func (s *Source) param(name string) string {
	for _, c := range s.columns {
		if strings.EqualFold(c.name, name) {
			return c.param
		}
	}
	return "?"
}

// fields completes the select list of a query. If the table needs checks, it
// adds a last column for them, which query reads and removes. That holds the
// index of a column whose text would be changed, or NULL. Set all unless the
// list has only the columns that rows are walked by.
func (s *Source) fields(list string, all bool) string {
	if !s.checked {
		return list
	}
	var cases string
	for i, c := range s.columns {
		walked := s.walkedBy(c.name)
		if c.charset != "" && (walked || all) {
			cases += fmt.Sprintf(" WHEN %s THEN %d", c.changed(walked), i)
		}
	}
	if cases == "" {
		return list + ", NULL"
	}
	return list + ", CASE" + cases + " END"
}

// checkText returns an error if the last column that fields added names one.
func (s *Source) checkText(found sql.NullInt64) error {
	if !found.Valid {
		return nil
	}
	c := s.columns[found.Int64]
	return fmt.Errorf("column %q: a value in character set %s does not convert to Unicode exactly, so the row cannot be archived safely", c.name, c.charset)
}

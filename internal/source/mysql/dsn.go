package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// open prepares a connection pool. It overrides the driver options that change
// how values arrive here, because the changed values would be archived and the
// original rows deleted.
func open(dsn string) (*sql.DB, error) {
	conn, err := connector(dsn, func(*mysql.Config) {})
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(checkedConnector{conn}), nil
}

// connector parses the DSN for open and openTarget. The function can change
// more options.
func connector(dsn string, change func(*mysql.Config)) (driver.Connector, error) {
	cfg, err := parseDSN(inUTC(dsn))
	if err != nil {
		return nil, err
	}
	// A time.Time cannot hold a zero date, nor tell a DATE from a DATETIME.
	cfg.ParseTime = false
	// Without prepared statements the server sends numbers as text, and rounds
	// a FLOAT to about six digits.
	cfg.InterpolateParams = false
	// This one renames the columns.
	cfg.ColumnsWithAlias = false
	// A TINYINT(1) can hold more than true and false.
	if err := cfg.Apply(mysql.TinyInt1IsBool(false)); err != nil {
		return nil, err
	}
	// Without a scope, @@ sets the isolation level of the next transaction only,
	// which checkSession cannot see.
	for name, value := range cfg.Params {
		set := strings.ToLower(strings.ReplaceAll(name+"="+value, "`", ""))
		for _, isolation := range []string{"@@transaction_isolation", "@@tx_isolation"} {
			if strings.Contains(set, isolation) {
				return nil, fmt.Errorf("%s cannot be checked; remove the @@ in the DSN", isolation)
			}
		}
	}
	change(cfg)
	conn, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errDSN // err can repeat parts of the DSN
	}
	return conn, nil
}

// inUTC makes UTC the time zone of the session. TIMESTAMP values arrive as local
// time, and when clocks are set back, two different times would look the same.
//
// The option goes before the others, so that a time zone among them wins. The
// scope matters too: the server applies GLOBAL to the names without one that
// follow it.
func inUTC(dsn string) string {
	const zone = "?@@session.time_zone=%27%2B00:00%27"
	// This finds the options in the same way as the driver.
	db := strings.LastIndexByte(dsn, '/')
	if db < 0 {
		return dsn // invalid, for the driver to report
	}
	if i := strings.IndexByte(dsn[db:], '?'); i >= 0 {
		return dsn[:db+i] + zone + "&" + dsn[db+i+1:]
	}
	return dsn + zone
}

// checkedConnector checks every connection, because the server's configuration
// can change while a job runs.
type checkedConnector struct{ driver.Connector }

func (c checkedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkSession(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// checkSession refuses settings that make the server change values. It asks the
// server for them, because the DSN can set them in many ways, and the server's
// own configuration can too.
func checkSession(ctx context.Context, conn driver.Conn) error {
	vars, err := sessionVariables(ctx, conn)
	if err != nil {
		return err
	}
	// The results are what is archived. The other two apply to the keys that
	// rows are deleted by.
	for _, name := range []string{"character_set_results", "character_set_client", "character_set_connection"} {
		if vars[name] != "UTF8MB4" {
			return fmt.Errorf("%s is %q, which can change text; use charset=utf8mb4 in the DSN, and no other character set or collation",
				name, strings.ToLower(vars[name]))
		}
	}
	if strings.Contains(vars["sql_mode"], "PAD_CHAR_TO_FULL_LENGTH") {
		return errors.New("sql_mode has PAD_CHAR_TO_FULL_LENGTH, which adds spaces to CHAR values; set a sql_mode without it in the DSN")
	}
	for _, name := range []string{"transaction_isolation", "tx_isolation"} { // the second is the older name
		if vars[name] == "READ-UNCOMMITTED" {
			return fmt.Errorf("%s is READ-UNCOMMITTED, which reads values that may never be committed; set another one in the DSN", name)
		}
	}
	if vars["autocommit"] != "ON" {
		return errors.New("autocommit is off, so reads can be out of date and deletes are not kept; set autocommit=1 in the DSN")
	}
	// Only MariaDB has this one.
	if v := vars["system_versioning_asof"]; v != "" && v != "DEFAULT" {
		return errors.New("system_versioning_asof is set, which reads old versions of rows; remove it, or set system_versioning_asof=DEFAULT in the DSN")
	}
	return nil
}

// sessionVariables returns the settings that checkSession needs, in upper case.
// Those that the server does not know are missing.
func sessionVariables(ctx context.Context, conn driver.Conn) (map[string]string, error) {
	q, ok := conn.(driver.QueryerContext)
	if !ok {
		return nil, fmt.Errorf("cannot query with a %T", conn)
	}
	rows, err := q.QueryContext(ctx, `SHOW SESSION VARIABLES WHERE Variable_name IN ('character_set_client',
		'character_set_connection', 'character_set_results', 'sql_mode', 'transaction_isolation', 'tx_isolation',
		'autocommit', 'system_versioning_asof')`, nil)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	vars := map[string]string{}
	row := make([]driver.Value, len(rows.Columns()))
	for {
		if err := rows.Next(row); err == io.EOF {
			return vars, nil
		} else if err != nil {
			return nil, err
		}
		if len(row) != 2 {
			return nil, fmt.Errorf("SHOW VARIABLES returned %d columns", len(row))
		}
		vars[strings.ToLower(text(row[0]))] = strings.ToUpper(text(row[1]))
	}
}

func text(v driver.Value) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}

package mysql

import (
	"strings"
	"testing"
)

func TestDecodeName(t *testing.T) {
	for _, tc := range []struct {
		raw, want string
		exact     bool
	}{
		{"test/Orders_2024", "test/Orders_2024", true},
		{"my@002dshop/order@0020items@002f@002e@0040", "my-shop/order items/.@", true},
		{"test/@65e5@672c", "test/日本", true},
		{"test/caf@0i", "test/caf\uFFFD", false},
		{"test/a@", "test/a\uFFFD", false},
		// Files from before the server encoded names.
		{"test/a-b", "test/#mysql50#a-b", true},
		{"test/#sql-ib12", "test/#mysql50##sql-ib12", true},
	} {
		if got, exact := decodeName(tc.raw); got != tc.want || exact != tc.exact {
			t.Errorf("%s: got %q, %v, want %q, %v", tc.raw, got, exact, tc.want, tc.exact)
		}
	}
}

func TestSameName(t *testing.T) {
	for _, tc := range []struct {
		listed, name string
		fold, want   bool
	}{
		{"test/a", "test/a", false, true},
		{"test/a", "test/A", false, false},
		{"test/a", "test/A", true, true},
		{"test/a", "test/ab", false, false},
		{"test/caf\uFFFD", "test/café", false, true},
		{"test/caf\uFFFD", "test/cafe", false, false},
	} {
		if got := sameName(tc.listed, tc.name, tc.fold); got != tc.want {
			t.Errorf("%+v: got %v", tc, got)
		}
	}
}

func TestComparedAs(t *testing.T) {
	int10 := comparedAs("int", "int(10) unsigned", "")
	for _, tc := range []struct {
		name, other string
		same        bool
	}{
		{"width", comparedAs("int", "int unsigned", ""), true},
		{"sign", comparedAs("int", "int(10)", ""), false},
		{"size", comparedAs("bigint", "bigint unsigned", ""), false},
	} {
		if (int10 == tc.other) != tc.same {
			t.Errorf("%s: %q and %q", tc.name, int10, tc.other)
		}
	}
	text := comparedAs("varchar", "varchar(10)", "utf8mb4_bin")
	if text != comparedAs("char", "char(20)", "utf8mb4_bin") || text == comparedAs("varchar", "varchar(10)", "utf8mb4_general_ci") {
		t.Error("only the collation of text matters")
	}
	if comparedAs("varchar", "varchar(9)", "utf8mb4_0900_bin") == comparedAs("char", "char(9)", "utf8mb4_0900_bin") ||
		comparedAs("varchar", "varchar(9)", "latin1_nopad_bin") == comparedAs("char", "char(9)", "latin1_nopad_bin") {
		t.Error("spaces at the end matter with some collations")
	}
	if comparedAs("decimal", "decimal(4,2)", "") == comparedAs("decimal", "decimal(4,0)", "") {
		t.Error("the digits of a DECIMAL matter")
	}
	if comparedAs("enum", "enum('a','b')", "x") == comparedAs("enum", "enum('b','a')", "x") {
		t.Error("the members of an ENUM matter")
	}
}

func TestReferenceQueries(t *testing.T) {
	s := &Source{
		cfg:      Config{Table: "t", Key: "id", Where: "old = 1 OR done"},
		keyIndex: " FORCE INDEX (`PRIMARY`)",
		references: []reference{
			{schema: "shop", table: "items", columns: []string{"a", "b"}, parents: []string{"x", "y"}},
			{schema: "db", table: "t", columns: []string{"parent"}, parents: []string{"id"}, skipOwn: true},
		},
		parentLocks: []parentLock{{"xy", []string{"x", "y"}}},
	}
	check := func(got, want string) {
		t.Helper()
		if got != want {
			t.Errorf("got  %s\nwant %s", got, want)
		}
	}
	const free = "(SELECT 1 FROM `shop`.`items` AS `t_` WHERE `t_`.`a` = `t`.`x` AND `t_`.`b` = `t`.`y` LIMIT 1) IS NULL" +
		" AND (SELECT 1 FROM `db`.`t` AS `t_` WHERE `t_`.`parent` = `t`.`id` AND `t_`.`id` <> `t`.`id` LIMIT 1) IS NULL"
	q, _, err := s.selectQuery(int64(5), nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	check(q, "SELECT * FROM `t` WHERE (old = 1 OR done) AND `id` > ? AND "+free+" ORDER BY `id` LIMIT ?")
	check(strings.Join(s.lockQueries(2), "\n"),
		"SELECT COUNT(*) FROM `t` FORCE INDEX (`PRIMARY`) WHERE `id` IN (?,?) FOR UPDATE\n"+
			"SELECT COUNT(*) FROM `t` AS a FORCE INDEX (`PRIMARY`) STRAIGHT_JOIN `t` AS b FORCE INDEX (`xy`)"+
			" ON b.`x` = a.`x` AND b.`y` = a.`y` WHERE a.`id` IN (?,?) FOR UPDATE")
	check(s.unreferencedQuery(2), "SELECT `id` FROM `t` FORCE INDEX (`PRIMARY`) WHERE `id` IN (?,?) AND (old = 1 OR done) AND "+
		strings.ReplaceAll(free, " LIMIT 1", " LIMIT 1 LOCK IN SHARE MODE")+" FOR UPDATE")
}

package mysql

import (
	"math"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
)

func TestSame(t *testing.T) {
	for _, tc := range []struct {
		a, b    any
		sqlType string
		want    bool
	}{
		{nil, nil, "int", true},
		{nil, "", "text", false},
		{"", nil, "text", false},
		{"a", "A", "text", false},
		{"a", "a ", "text", false},
		{int64(1), int64(1), "int", true},
		{int64(1), uint64(1), "int", false},
		{[]byte{}, []byte{}, "blob", true},
		{[]byte{}, nil, "blob", false},
		{[]byte{0}, []byte{}, "blob", false},
		{0.0, math.Copysign(0, -1), "double", false},
		{"1.10", "1.1", "decimal(5,2)", false},
		{`{"a": 1.10}`, `{"a": 1.1}`, "json", true},
		{`{"a": [1.0, null]}`, `{"a": [1, null]}`, "json", true},
		{`{"a": 1.10}`, `{"a": 1.1}`, "text", false},
		{`{"a": 12345678901234567890.12}`, `{"a": 1.2345678901234567e19}`, "json", false},
		{`{"a": 1}`, `{"a": "1"}`, "json", false},
		{`{"a": 1}`, `{"a": 1, "b": 1}`, "json", false},
		{`{"a": 1}`, `{"b": 1}`, "json", false},
		{`[1, 2]`, `[2, 1]`, "json", false},
		{`[1, 2]`, `[1]`, "json", false},
		{`"a"`, `"b"`, "json", false},
		{`[-0]`, `[0]`, "json", false},
		{`[-0.0]`, `[0.0]`, "json", false},
		{`[-0]`, `[-0.0]`, "json", true},
		{`[0.0]`, `[0]`, "json", true},
		{`1`, `1 1`, "json", false},
	} {
		if got := same(tc.a, tc.b, tc.sqlType); got != tc.want {
			t.Errorf("same(%v, %v, %s) = %v", tc.a, tc.b, tc.sqlType, got)
		}
	}
}

func TestSignedZeros(t *testing.T) {
	for text, want := range map[string]string{
		`-0`:                       `-0.0`,
		`[-0, 1, -0]`:              `[-0.0, 1, -0.0]`,
		`{"a": -0}`:                `{"a": -0.0}`,
		`[-0.0, -0.5, -0.01, -10]`: `[-0.0, -0.5, -0.01, -10]`,
		`[1e-05, 1e-0, 0, 10-0]`:   `[1e-05, 1e-0, 0, 10-0]`,
		`{"-0": "-0", "\\": -0}`:   `{"-0": "-0", "\\": -0.0}`,
		`["a\", -0, ", -0]`:        `["a\", -0, ", -0.0]`,
	} {
		if got := signedZeros(text); got != want {
			t.Errorf("%s became %s", text, got)
		}
	}
}

func TestChangesMeaning(t *testing.T) {
	for _, tc := range []struct {
		archived, now string
		want          bool
	}{
		{"double", "float", true},
		{"float", "double", true},
		{"float(10,2)", "float", false},
		{"float unsigned", "float", false},
		{"", "float", false}, // an older version did not record the type
		{"text", "json", true},
		{"json", "longtext", false}, // MariaDB has no other type for it
		{"timestamp", "datetime", true},
		{"datetime(6)", "timestamp(6)", true},
		{"timestamp", "timestamp(6)", false},
		{"int(11)", "int", false}, // the same type in MySQL 5.7 and 8.4
		{"int", "bigint unsigned", false},
	} {
		if got := changesMeaning(tc.archived, tc.now); got != tc.want {
			t.Errorf("%q to %q: got %v", tc.archived, tc.now, got)
		}
	}
}

func TestHasEmptyMember(t *testing.T) {
	for sqlType, want := range map[string]bool{
		"enum('')":           true,
		"enum('a','')":       true,
		"enum('','a')":       true,
		"enum('a')":          false,
		"enum('''')":         false,
		"enum('a''','b')":    false,
		"enum(',')":          false,
		"enum(''',''')":      false,
		"enum(''',''','')":   true,
		"enum('a','b,'',c')": false,
	} {
		if got := hasEmptyMember(sqlType); got != want {
			t.Errorf("%s: got %v", sqlType, got)
		}
	}
}

func TestGeneratedColumns(t *testing.T) {
	for extra, want := range map[string]bool{
		"":                  false,
		"auto_increment":    false,
		"DEFAULT_GENERATED": false,
		"DEFAULT_GENERATED on update CURRENT_TIMESTAMP": false,
		"INVISIBLE":                   false,
		"VIRTUAL GENERATED":           true,
		"STORED GENERATED, INVISIBLE": true,
		"PERSISTENT":                  true,
	} {
		if got := generatedRE.MatchString(extra); got != want {
			t.Errorf("%q: got %v", extra, got)
		}
	}
}

func TestAsKind(t *testing.T) {
	for _, tc := range []struct {
		v    any
		kind core.Kind
		want any // nil for an error
	}{
		{int64(5), core.KindUint, uint64(5)},
		{int64(-5), core.KindUint, nil},
		{uint64(5), core.KindInt, int64(5)},
		{uint64(math.MaxUint64), core.KindInt, nil},
		{int64(5), core.KindString, nil},
		{int64(5), core.KindFloat, nil},
		{"5", core.KindInt, nil},
		{"5", core.KindBytes, nil},
		{[]byte("5"), core.KindString, nil},
		{1.5, core.KindFloat, 1.5},
	} {
		got, err := asKind(tc.v, tc.kind)
		if got != tc.want || (err == nil) != (tc.want != nil) {
			t.Errorf("asKind(%T %v, %s) = %v, %v", tc.v, tc.v, tc.kind, got, err)
		}
	}
}

func TestBatches(t *testing.T) {
	target := &Target{s: &Source{columns: []column{{name: "id"}, {name: "v"}}}, maxPacket: 1000}
	p := &plan{insert: [][2]int{{0, 0}, {1, 1}}}
	for _, size := range []int{10, 10, 500, 10, 900, 900, 10} {
		p.rows = append(p.rows, []any{int64(1), strings.Repeat("x", size)})
		p.keys = append(p.keys, int64(1))
	}
	got, err := target.batches(p)
	if err != nil {
		t.Fatal(err)
	}
	next := 0
	for _, b := range got {
		if b[0] != next || b[1] <= b[0] {
			t.Fatalf("batches %v leave out or repeat rows", got)
		}
		next = b[1]
	}
	if next != len(p.rows) || len(got) != 6 {
		t.Errorf("got %v", got)
	}
	p.rows[1][1] = strings.Repeat("x", 1001)
	if _, err := target.batches(p); err == nil || !strings.Contains(err.Error(), `"v"`) {
		t.Errorf("got the error %v", err)
	}
}

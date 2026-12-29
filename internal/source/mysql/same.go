package mysql

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"math/big"
	"regexp"
	"strings"
)

// same reports whether the table returns the value that is in the archive.
func same(archived, stored any, sqlType string) bool {
	switch a := archived.(type) {
	case []byte:
		s, ok := stored.([]byte)
		return ok && bytes.Equal(a, s)
	case float64:
		s, ok := stored.(float64)
		return ok && math.Float64bits(a) == math.Float64bits(s) // tells -0 from 0
	case string:
		if s, ok := stored.(string); ok && a != s && sqlType == "json" {
			return sameJSON(a, s)
		}
	}
	return archived == stored
}

// sameJSON compares two JSON texts of a MySQL column. A number in one can be a
// DECIMAL, such as 1.10, which is only possible for a value that was made from
// a DECIMAL. The text does not show it, so the number comes back as 1.1. Numbers
// that lose digits are not the same.
func sameJSON(a, b string) bool {
	x, okX := parseJSON(a)
	y, okY := parseJSON(b)
	return okX && okY && sameNode(x, y)
}

func parseJSON(text string) (v any, ok bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	if dec.Decode(&v) != nil {
		return nil, false
	}
	_, err := dec.Token()
	return v, err == io.EOF
}

func sameNode(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if w, found := y[k]; !found || !sameNode(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !sameNode(x[i], y[i]) {
				return false
			}
		}
		return true
	case json.Number:
		y, ok := b.(json.Number)
		if !ok {
			return false
		}
		if x == y {
			return true
		}
		// The server writes no larger exponents than those of a DOUBLE.
		p, okP := new(big.Rat).SetString(x.String())
		q, okQ := new(big.Rat).SetString(y.String())
		return okP && okQ && p.Cmp(q) == 0 && (p.Sign() != 0 || negative(x) == negative(y))
	}
	return a == b
}

// negative also tells -0 from 0, which a Rat does not.
func negative(n json.Number) bool { return strings.HasPrefix(n.String(), "-") }

// jsonTokenRE finds the texts and the numbers in JSON.
var jsonTokenRE = regexp.MustCompile(`"(?:[^"\\]|\\.)*"|[-0-9][-+.0-9eE]*`)

// signedZeros writes every -0 in a JSON text as -0.0. MySQL 5.7 returns the
// first for the DOUBLE -0.0, but reads it as the integer 0.
func signedZeros(text string) string {
	if !strings.Contains(text, "-0") {
		return text
	}
	return jsonTokenRE.ReplaceAllStringFunc(text, func(token string) string {
		if token == "-0" {
			return "-0.0"
		}
		return token
	})
}

// changesMeaning reports whether a column can return the archived text or number
// and still have another value. Comparing cannot find that, so such a change of
// the type is refused.
//
//   - FLOAT and DOUBLE: 0.1 is not the same number in both.
//   - JSON: other texts are rewritten, and repeated keys are lost.
//   - TIMESTAMP is a moment. What it reads as depends on the time zone, which is
//     not so for a DATETIME or a text.
func changesMeaning(archived, now string) bool {
	from, to := baseType(archived), baseType(now)
	if archived == "" || now == "" || from == to {
		return false
	}
	return to == "float" || to == "double" || to == "json" || to == "timestamp" || from == "timestamp"
}

// baseType returns a type without its size and options.
func baseType(sqlType string) string {
	if i := strings.IndexAny(sqlType, "( "); i >= 0 {
		return sqlType[:i]
	}
	return sqlType
}

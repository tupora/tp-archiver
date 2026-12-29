package mysql

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"math/big"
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
		return okP && okQ && p.Cmp(q) == 0
	}
	return a == b
}

package format

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
)

// codec writes and reads a format.
type codec interface {
	core.Encoder
	core.Decoder
}

var codecs = []codec{JSONL{}, JSONL{Gzip: true}, Parquet{}}

// exactValues has the values of each kind that are easiest to get wrong.
func exactValues() *core.Chunk {
	return &core.Chunk{
		Columns: []core.Column{
			{Name: "id", Kind: core.KindInt},
			{Name: "big", Kind: core.KindUint},
			{Name: "price", Kind: core.KindFloat},
			{Name: "note \"é\"", Kind: core.KindString},
			{Name: "raw", Kind: core.KindBytes},
		},
		Rows: [][]any{
			{int64(math.MinInt64), uint64(math.MaxUint64), 0.1, "", []byte{}},
			{int64(math.MaxInt64), uint64(math.MaxInt64) + 1, math.MaxFloat64, "null", []byte{0, 255}},
			{int64(1<<53 + 1), uint64(1<<53 + 1), math.SmallestNonzeroFloat64, "<&>\u2028\x00\\\n😀 ", bytes.Repeat([]byte{7}, 100_000)},
			{int64(0), uint64(0), math.Copysign(0, -1), "12345678901234567890.10", []byte("null")},
			{nil, nil, nil, nil, nil},
		},
	}
}

func TestDecode(t *testing.T) {
	for _, f := range codecs {
		t.Run(f.Ext(), func(t *testing.T) {
			want := exactValues()
			data, err := f.Encode(want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := f.Decode(data, want.Columns)
			if err != nil {
				t.Fatal(err)
			}
			for i := range data {
				data[i] = 'x' // the chunk must not refer to it
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %v\nwant %v", got, want)
			}
			if !math.Signbit(got.Rows[3][2].(float64)) {
				t.Error("the sign of -0 is lost")
			}
		})
	}
}

// TestDecodeTruncated checks that no part of a file passes for a whole one. The
// checksum finds this first, but a decoder must not hide it.
func TestDecodeTruncated(t *testing.T) {
	c := exactValues()
	for _, f := range codecs {
		data, err := f.Encode(c)
		if err != nil {
			t.Fatal(err)
		}
		for _, size := range []int{1, len(data) / 2, len(data) - 2} {
			if got, err := f.Decode(data[:size], c.Columns); err == nil && got.Len() == c.Len() {
				t.Errorf("%s: %d of %d bytes were decoded as if complete", f.Ext(), size, len(data))
			}
		}
	}
}

func TestDecodeJSONLErrors(t *testing.T) {
	columns := []core.Column{{Name: "id", Kind: core.KindInt}, {Name: "raw", Kind: core.KindBytes}}
	for name, tc := range map[string]struct{ data, want string }{
		"unknown column":     {`{"other":1}`, `"other" is not known`},
		"other order":        {`{"id":1,"raw":null}` + "\n" + `{"raw":null,"id":1}`, "not in the same place"},
		"column missing":     {`{"id":1,"raw":null}` + "\n" + `{"id":1}`, "fewer columns"},
		"column twice":       {`{"id":1}` + "\n" + `{"id":1,"id":2}`, "not in the same place"},
		"fraction":           {`{"id":1.5}`, "invalid syntax"},
		"too large":          {`{"id":9223372036854775808}`, "out of range"},
		"text for a number":  {`{"id":"1"}`, "kind int"},
		"number for bytes":   {`{"raw":1}`, "kind bytes"},
		"not base64":         {`{"raw":"a?"}`, "base64"},
		"nested":             {`{"id":{"a":1}}`, "kind int"},
		"not an object":      {`[1]`, "not an object"},
		"text after the row": {`{"id":1} x`, "invalid character"},
	} {
		if _, err := (JSONL{}).Decode([]byte(tc.data), columns); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want an error with %q", name, err, tc.want)
		}
	}
}

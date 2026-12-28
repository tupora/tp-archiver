package format

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/tupora/tp-archiver/internal/core"
)

func sample() *core.Chunk {
	return &core.Chunk{
		Columns: []core.Column{
			{Name: "id", Kind: core.KindInt},
			{Name: "big", Kind: core.KindUint},
			{Name: "price", Kind: core.KindFloat},
			{Name: "note", Kind: core.KindString},
			{Name: "raw", Kind: core.KindBytes},
		},
		Rows: [][]any{
			{int64(1), uint64(math.MaxUint64), 1.5, "hi \"there\"", []byte{0, 255}},
			{int64(2), nil, nil, nil, nil},
		},
		Keys: []any{int64(1), int64(2)},
	}
}

func TestJSONL(t *testing.T) {
	want := `{"id":1,"big":18446744073709551615,"price":1.5,"note":"hi \"there\"","raw":"AP8="}
{"id":2,"big":null,"price":null,"note":null,"raw":null}
`
	plain, err := JSONL{}.Encode(sample())
	if err != nil || string(plain) != want {
		t.Fatalf("got %s, %v", plain, err)
	}
	zipped, err := JSONL{Gzip: true}.Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(zipped))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(zr); err != nil || string(got) != want {
		t.Fatalf("got %s, %v", got, err)
	}
}

func parquetTable(t *testing.T, c *core.Chunk) arrow.Table {
	t.Helper()
	data, err := Parquet{}.Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data),
		parquet.NewReaderProperties(memory.DefaultAllocator), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Release)
	return tbl
}

// TestParquetWideRows writes values, and pages, that are larger than the
// window of the compression, from several goroutines at once.
func TestParquetWideRows(t *testing.T) {
	for worker := range 6 {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(1, uint64(worker)))
			c := &core.Chunk{Columns: []core.Column{{Name: "body", Kind: core.KindBytes}}}
			for i := range 200 {
				body := make([]byte, 50_000)
				if i%50 == 0 {
					body = make([]byte, 3<<20)
				}
				for j := range body {
					body[j] = byte(r.IntN(4)) // compresses to about a quarter
				}
				c.Rows = append(c.Rows, []any{body})
			}
			tbl := parquetTable(t, c)
			n := 0
			for _, part := range tbl.Column(0).Data().Chunks() {
				for i := range part.Len() {
					if !bytes.Equal(part.(*array.Binary).Value(i), c.Rows[n][0].([]byte)) {
						t.Fatalf("row %d differs", n)
					}
					n++
				}
			}
			if n != len(c.Rows) {
				t.Fatalf("got %d rows", n)
			}
		})
	}
}

func TestParquetRoundTrip(t *testing.T) {
	tbl := parquetTable(t, sample())
	if tbl.NumRows() != 2 || tbl.NumCols() != 5 {
		t.Fatalf("got %d rows, %d columns", tbl.NumRows(), tbl.NumCols())
	}
	big := tbl.Column(1).Data().Chunk(0).(*array.Uint64)
	if big.Value(0) != math.MaxUint64 || !big.IsNull(1) {
		t.Fatalf("unexpected uint column: %v", big)
	}
	raw := tbl.Column(4).Data().Chunk(0).(*array.Binary)
	if !bytes.Equal(raw.Value(0), []byte{0, 255}) || !raw.IsNull(1) {
		t.Fatalf("unexpected bytes column: %v", raw)
	}
}

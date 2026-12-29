package format

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/tupora/tp-archiver/internal/core"
)

// Parquet writes and reads one zstd-compressed Parquet file per chunk.
type Parquet struct{}

// Ext implements core.Encoder.
func (Parquet) Ext() string { return ".parquet" }

func arrowType(k core.Kind) arrow.DataType {
	switch k {
	case core.KindInt:
		return arrow.PrimitiveTypes.Int64
	case core.KindUint:
		return arrow.PrimitiveTypes.Uint64
	case core.KindFloat:
		return arrow.PrimitiveTypes.Float64
	case core.KindBytes:
		return arrow.BinaryTypes.Binary
	default:
		return arrow.BinaryTypes.String
	}
}

// Encode implements core.Encoder.
func (Parquet) Encode(c *core.Chunk) ([]byte, error) {
	fields := make([]arrow.Field, len(c.Columns))
	for i, col := range c.Columns {
		fields[i] = arrow.Field{Name: col.Name, Type: arrowType(col.Kind), Nullable: true}
	}
	schema := arrow.NewSchema(fields, nil)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for n, row := range c.Rows {
		for i, v := range row {
			if err := appendValue(b.Field(i), v); err != nil {
				return nil, fmt.Errorf("row %d column %q: %w", n, c.Columns[i].Name, err)
			}
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	var out bytes.Buffer
	w, err := pqarrow.NewFileWriter(schema, &out,
		// The batch is how many values are written before a page may end. The
		// default of 1024 makes one huge page out of a chunk with wide rows.
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithBatchSize(64)),
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	if err := w.Write(rec); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func appendValue(b array.Builder, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	ok := false
	switch b := b.(type) {
	case *array.Int64Builder:
		var x int64
		if x, ok = v.(int64); ok {
			b.Append(x)
		}
	case *array.Uint64Builder:
		var x uint64
		if x, ok = v.(uint64); ok {
			b.Append(x)
		}
	case *array.Float64Builder:
		var x float64
		if x, ok = v.(float64); ok {
			b.Append(x)
		}
	case *array.BinaryBuilder:
		var x []byte
		if x, ok = v.([]byte); ok {
			b.Append(x)
		}
	case *array.StringBuilder:
		var x string
		if x, ok = v.(string); ok {
			b.Append(x)
		}
	}
	if !ok {
		return fmt.Errorf("unexpected value of type %T", v)
	}
	return nil
}

// Decode implements core.Decoder. The file has the kinds of its columns.
func (Parquet) Decode(data []byte, _ []core.Column) (*core.Chunk, error) {
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data),
		parquet.NewReaderProperties(memory.DefaultAllocator), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	c := &core.Chunk{Columns: make([]core.Column, tbl.NumCols()), Rows: make([][]any, tbl.NumRows())}
	cells := make([]any, len(c.Columns)*len(c.Rows))
	for n := range c.Rows {
		c.Rows[n] = cells[n*len(c.Columns) : (n+1)*len(c.Columns)]
	}
	for i := range c.Columns {
		field := tbl.Schema().Field(i)
		kind, ok := kindOf(field.Type)
		if !ok {
			return nil, fmt.Errorf("column %q has the unexpected type %s", field.Name, field.Type)
		}
		c.Columns[i] = core.Column{Name: field.Name, Kind: kind}
		n := 0
		for _, part := range tbl.Column(i).Data().Chunks() {
			for j := range part.Len() {
				c.Rows[n][i] = valueAt(part, j)
				n++
			}
		}
	}
	return c, nil
}

// kindOf is the reverse of arrowType.
func kindOf(t arrow.DataType) (core.Kind, bool) {
	for _, k := range []core.Kind{core.KindString, core.KindInt, core.KindUint, core.KindFloat, core.KindBytes} {
		if arrow.TypeEqual(arrowType(k), t) {
			return k, true
		}
	}
	return 0, false
}

// valueAt copies one value, so that it does not keep the file's memory.
func valueAt(a arrow.Array, i int) any {
	if a.IsNull(i) {
		return nil
	}
	switch a := a.(type) {
	case *array.Int64:
		return a.Value(i)
	case *array.Uint64:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.Binary:
		return append([]byte{}, a.Value(i)...)
	default:
		return strings.Clone(a.(*array.String).Value(i))
	}
}

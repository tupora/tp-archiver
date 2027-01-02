// Package format holds the file encoders and decoders for archived chunks.
package format

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"

	"github.com/tupora/tp-archiver/internal/core"
)

// JSONL writes and reads one gzip-compressed or plain JSON object per row, with
// columns in table order. Binary values are base64 strings.
type JSONL struct {
	Gzip bool
}

// Ext implements core.Encoder.
func (e JSONL) Ext() string {
	if e.Gzip {
		return ".jsonl.gz"
	}
	return ".jsonl"
}

// Encode implements core.Encoder.
func (e JSONL) Encode(c *core.Chunk) ([]byte, error) {
	var out bytes.Buffer
	if !e.Gzip {
		err := writeRows(&out, c)
		return out.Bytes(), err
	}
	zw := gzip.NewWriter(&out)
	if err := writeRows(zw, c); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// writeRows writes one row at a time, so that the uncompressed text of a chunk
// is never held as a whole.
func writeRows(w io.Writer, c *core.Chunk) error {
	names := make([][]byte, len(c.Columns))
	for i, col := range c.Columns {
		name, err := json.Marshal(col.Name)
		if err != nil {
			return err
		}
		names[i] = name
	}
	var line bytes.Buffer
	for n, row := range c.Rows {
		line.Reset()
		line.WriteByte('{')
		for i, name := range names {
			if i > 0 {
				line.WriteByte(',')
			}
			val, err := json.Marshal(row[i])
			if err != nil {
				return fmt.Errorf("row %d column %q: %w", n, c.Columns[i].Name, err)
			}
			line.Write(name)
			line.WriteByte(':')
			line.Write(val)
		}
		line.WriteString("}\n")
		if _, err := w.Write(line.Bytes()); err != nil {
			return err
		}
	}
	return nil
}

// Decode implements core.Decoder. The kinds come from columns, because a file
// does not show whether a text is a binary value.
func (e JSONL) Decode(data []byte, columns []core.Column) (*core.Chunk, error) {
	if !e.Gzip {
		return readRows(bytes.NewReader(data), columns)
	}
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return readRows(zr, columns)
}

// readRows reads one row at a time, so that the uncompressed text of a chunk is
// never held as a whole.
func readRows(r io.Reader, columns []core.Column) (*core.Chunk, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	c := &core.Chunk{}
	for n := 0; ; n++ {
		if start, err := dec.Token(); err == io.EOF {
			return c, nil
		} else if err != nil {
			return nil, fmt.Errorf("row %d: %w", n, err)
		} else if start != json.Delim('{') {
			return nil, fmt.Errorf("row %d: found %v, not an object", n, start)
		}
		row, err := readRow(dec, c, columns)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", n, err)
		}
		c.Rows = append(c.Rows, row)
	}
}

// readRow reads the rest of an object after its opening brace. The first row
// sets the columns of the chunk, and the others must have the same.
func readRow(dec *json.Decoder, c *core.Chunk, columns []core.Column) ([]any, error) {
	first := len(c.Rows) == 0
	row := make([]any, 0, len(c.Columns))
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, err
		}
		name := token.(string) // the decoder accepts nothing else here
		if first {
			i := slices.IndexFunc(columns, func(col core.Column) bool { return col.Name == name })
			if i < 0 {
				return nil, fmt.Errorf("column %q is not known, so its type is not known either", name)
			}
			c.Columns = append(c.Columns, columns[i])
		}
		if len(row) >= len(c.Columns) || c.Columns[len(row)].Name != name {
			return nil, fmt.Errorf("column %q is not in the same place as in the first row", name)
		}
		if token, err = dec.Token(); err != nil {
			return nil, err
		}
		v, err := parseValue(token, c.Columns[len(row)].Kind)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", name, err)
		}
		row = append(row, v)
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	if len(row) != len(c.Columns) {
		return nil, errors.New("has fewer columns than the first row")
	}
	return row, nil
}

// parseValue turns a JSON value into the Go type that kind promises, without
// rounding numbers.
func parseValue(token json.Token, kind core.Kind) (any, error) {
	switch x := token.(type) {
	case nil:
		return nil, nil
	case json.Number:
		switch kind {
		case core.KindInt:
			return strconv.ParseInt(x.String(), 10, 64)
		case core.KindUint:
			return strconv.ParseUint(x.String(), 10, 64)
		case core.KindFloat:
			return strconv.ParseFloat(x.String(), 64)
		}
	case string:
		switch kind {
		case core.KindString:
			return x, nil
		case core.KindBytes:
			return base64.StdEncoding.Strict().DecodeString(x)
		}
	}
	return nil, fmt.Errorf("found %T where a value of kind %s belongs", token, kind)
}

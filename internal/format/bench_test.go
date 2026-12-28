package format

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
)

// benchChunk is like the chunks of the comparison with pt-archiver.
func benchChunk() *core.Chunk {
	c := &core.Chunk{Columns: []core.Column{
		{Name: "id", Kind: core.KindUint}, {Name: "created_at"}, {Name: "updated_at"},
		{Name: "customer", Kind: core.KindInt}, {Name: "payload"},
	}}
	for i := range 1000 {
		sum := md5.Sum(fmt.Append(nil, i))
		c.Rows = append(c.Rows, []any{uint64(i), fmt.Sprintf("2020-01-01 00:%02d:%02d", i/60, i%60), "2020-01-02 00:00:00",
			int64(i % 1000), strings.Repeat(hex.EncodeToString(sum[:]), 6)})
	}
	return c
}

func BenchmarkEncode(b *testing.B) {
	c := benchChunk()
	for name, e := range map[string]core.Encoder{"parquet": Parquet{}, "jsonl": JSONL{}, "jsonl.gz": JSONL{Gzip: true}} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := e.Encode(c); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

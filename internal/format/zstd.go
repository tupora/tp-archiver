package format

import (
	"runtime"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/zstd"
)

// zstdCodec compresses Parquet pages with less memory than arrow-go's codec.
// That one allocates 16 MB for each encoder, and the garbage collector keeps
// removing encoders from its pool. Pages are compressed one by one and hold
// about 1 MB, so a larger window than that gains nothing.
type zstdCodec struct {
	compress.Codec // arrow-go's, for reading
	enc            *zstd.Encoder
}

func init() {
	codec, err := compress.GetCodec(compress.Codecs.Zstd)
	if err != nil {
		panic(err)
	}
	// Apart from memory, the options are those that arrow-go uses. The encoder
	// can be shared. More than four pages at once have to wait.
	enc, err := zstd.NewWriter(nil,
		zstd.WithZeroFrames(true),
		zstd.WithAllLitEntropyCompression(true),
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(min(4, runtime.GOMAXPROCS(0))),
		zstd.WithWindowSize(1<<20),
		zstd.WithLowerEncoderMem(true))
	if err != nil {
		panic(err)
	}
	compress.RegisterCodec(compress.Codecs.Zstd, zstdCodec{codec, enc})
}

// Encode implements compress.Codec.
func (z zstdCodec) Encode(dst, src []byte) []byte {
	return z.enc.EncodeAll(src, dst[:0])
}

// EncodeLevel implements compress.Codec. Parquet only uses the default level.
func (z zstdCodec) EncodeLevel(dst, src []byte, _ int) []byte {
	return z.Encode(dst, src)
}

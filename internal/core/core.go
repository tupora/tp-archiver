// Package core defines the engine-agnostic archiving contracts and the runner
// that drives them. Database engines implement Source, storage backends
// implement Sink, and file formats implement Encoder. For the way back, engines
// implement Target and formats implement Decoder.
package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
)

// ErrNotFound is returned by a Sink when the requested object does not exist.
var ErrNotFound = errors.New("object not found")

// Mode selects what a job does with the rows it selects.
type Mode string

const (
	// ModeArchive writes rows to the sink, verifies them, then deletes them.
	ModeArchive Mode = "archive"
	// ModeCopy writes rows to the sink and leaves the source untouched.
	ModeCopy Mode = "copy"
	// ModePurge deletes rows without writing them anywhere.
	ModePurge Mode = "purge"
)

// Kind is the portable type of a column. Each kind has exactly one Go type,
// and a NULL of any kind is a nil value.
type Kind int

const (
	KindString Kind = iota // string; also used for decimals, dates and JSON
	KindInt                // int64
	KindUint               // uint64
	KindFloat              // float64
	KindBytes              // []byte
)

// kindNames are how manifests spell the kinds.
var kindNames = []string{KindString: "string", KindInt: "int", KindUint: "uint", KindFloat: "float", KindBytes: "bytes"}

// String returns the name of the kind.
func (k Kind) String() string {
	if k < 0 || int(k) >= len(kindNames) {
		return fmt.Sprintf("Kind(%d)", int(k))
	}
	return kindNames[k]
}

// MarshalText implements encoding.TextMarshaler.
func (k Kind) MarshalText() ([]byte, error) {
	if k < 0 || int(k) >= len(kindNames) {
		return nil, fmt.Errorf("unknown kind %d", int(k))
	}
	return []byte(kindNames[k]), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (k *Kind) UnmarshalText(text []byte) error {
	i := slices.Index(kindNames, string(text))
	if i < 0 {
		return fmt.Errorf("unknown kind of column %q", text)
	}
	*k = Kind(i)
	return nil
}

// Column is one column of a chunk.
type Column struct {
	Name string `json:"name"`
	Kind Kind   `json:"kind"`
	// Type is the type in the words of the database. It is empty if it is not
	// known. Targets use it to refuse a column that would change what the
	// values mean, and nothing else depends on it.
	Type string `json:"type,omitempty"`
}

// Chunk is one batch of rows read from a source.
type Chunk struct {
	Columns []Column
	// Rows is dropped as soon as the chunk has been encoded, to free memory.
	Rows [][]any
	// Keys holds the unique key of each row, in the same order as Rows. Rows
	// are always deleted by these keys, whatever order they were read in.
	Keys []any
	// Cursor is the position to continue reading from. Only the source knows
	// its meaning. It must survive a JSON round trip.
	Cursor any
}

// Len returns the number of rows in the chunk.
func (c *Chunk) Len() int { return len(c.Rows) }

// Reader reads eligible rows in chunks.
type Reader interface {
	// ReadChunk returns up to limit eligible rows that come after the cursor
	// of an earlier chunk. A nil cursor starts from the beginning.
	//
	// A nil chunk means there is nothing left to read. A chunk with no rows
	// means the scanned part held nothing eligible, and reading should
	// continue from its Cursor. ReadChunk is never called concurrently on the
	// same Reader.
	ReadChunk(ctx context.Context, cursor any, limit int) (*Chunk, error)
}

// Splitter is a Source that several readers can read at once.
type Splitter interface {
	Source
	// Split divides the table into parts for one run. Each call of next returns
	// a Reader for another part, or nil when there are no more. The limit is
	// the one that ReadChunk will be called with.
	//
	// No row may be in two parts, and every row that is eligible at the first
	// call of next must be in one. The exception is a row that changes its
	// place in the reading order during the run.
	//
	// Parts may be read concurrently, and while next is running. Calls of next
	// itself are never concurrent.
	Split(limit int) (next func(context.Context) (Reader, error))
}

// Source is a database table that rows are archived from.
type Source interface {
	Reader
	// DeleteChunk deletes the rows with the chunk's Keys and returns how many
	// were removed. It must not use Rows, which may be gone by then. It must be
	// safe to call concurrently for different chunks, and while ReadChunk is
	// running.
	DeleteChunk(ctx context.Context, c *Chunk) (int64, error)
	// Lag reports replication lag. Sources without a replica return zero.
	Lag(ctx context.Context) (time.Duration, error)
	Close() error
}

// Sink is a storage backend that holds archived chunks, manifests and state.
// Object names use forward slashes.
type Sink interface {
	Put(ctx context.Context, name string, data []byte) error
	// Get copies the object to w. It returns ErrNotFound when the object does
	// not exist. After any other error, w may hold part of it.
	Get(ctx context.Context, name string, w io.Writer) error
}

// Encoder serialises a chunk into a file format.
type Encoder interface {
	// Ext is the file extension, including the leading dot.
	Ext() string
	Encode(c *Chunk) ([]byte, error)
}

// Decoder reads the files that an Encoder wrote.
type Decoder interface {
	// Ext is the extension of the files, including the leading dot.
	Ext() string
	// Decode returns the columns and rows of a file, and leaves the other
	// fields of the chunk empty. Formats that do not store the kinds of the
	// columns take them from columns, and must refuse a column that is not
	// among them. The chunk must not refer to data.
	Decode(data []byte, columns []Column) (*Chunk, error)
}

// Target is a database table that archived rows are put back into.
type Target interface {
	// Columns returns the columns of the table.
	Columns() []Column
	// CountExisting returns how many rows of the chunk have a key that is
	// already in the table. It changes nothing, but reports the same problems
	// with the chunk's columns as InsertChunk.
	CountExisting(ctx context.Context, c *Chunk) (int64, error)
	// InsertChunk inserts the rows whose keys are not in the table yet, leaves
	// the others alone, and returns how many it inserted. After an error,
	// either all of them or none are in the table. A row that the table cannot
	// hold unchanged is an error.
	InsertChunk(ctx context.Context, c *Chunk) (int64, error)
	Close() error
}

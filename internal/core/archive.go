package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// Range selects chunks by sequence number, including both ends. The zero value
// of To is chunk 0, so use -1 for the last chunk.
type Range struct{ From, To int }

// All is the range of every chunk.
var All = Range{0, -1}

// archive gives access to the chunks that the runs of a job have written.
//
// A Sink cannot list its objects, so the state tells which chunks there are:
// those with numbers below NextSeq that are not unfinished. A crashed run can
// have left more files, but nothing was deleted because of those.
type archive struct {
	sink Sink
	st   State
	// unfinished has the chunks that are known to have no checkpoint, so that
	// none of their rows were deleted.
	unfinished map[int]bool
}

// openArchive loads the state that tells which chunks there are. It returns an
// error if that cannot be known.
func openArchive(ctx context.Context, sink Sink, job string) (*archive, error) {
	st, err := LoadState(ctx, sink, job)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%s not found: the job has never run, or its storage settings changed, or the file was deleted; "+
			"without it, nothing is known about the job's archive", statePath(job))
	}
	if err != nil {
		return nil, fmt.Errorf("load state: %w", err)
	}
	if st.Job != job || st.NextSeq < 0 {
		return nil, fmt.Errorf("%s is not the state of job %q", statePath(job), job)
	}
	unfinished := map[int]bool{}
	for _, seq := range st.Unfinished {
		unfinished[seq] = true
	}
	return &archive{sink, st, unfinished}, nil
}

// limits returns the first and last chunk of a range. If the job has written no
// chunks, last is lower than first.
func (a *archive) limits(r Range) (first, last int, err error) {
	last = a.st.NextSeq - 1
	if r == All {
		return 0, last, nil
	}
	if r.To == -1 {
		r.To = max(r.From, last)
	}
	if r.From < 0 || r.To < r.From {
		return 0, 0, fmt.Errorf("invalid range of chunks: %d to %d", r.From, r.To)
	}
	if last < 0 {
		return 0, 0, errors.New("the job has written no chunks yet")
	}
	if r.To > last {
		return 0, 0, fmt.Errorf("chunk %d does not exist: the last chunk of the job is %d", r.To, last)
	}
	return r.From, r.To, nil
}

// recorded reports whether an unfinished chunk with this number would be known.
func (a *archive) recorded(seq int) bool {
	return a.st.UnfinishedFrom != nil && seq >= *a.st.UnfinishedFrom
}

// damage is an error in the archive itself: something is missing, or it is not
// what the job wrote. Other errors mean that the storage could not be read,
// which says nothing about the archive.
type damage struct {
	object string
	msg    string
	// noManifest says that the chunk has no manifest at all.
	noManifest bool
}

func (d *damage) Error() string { return d.object + " " + d.msg }

// manifest reads and checks the manifest of a chunk. An error is either a
// *damage, or it means that the storage could not be read.
func (a *archive) manifest(ctx context.Context, seq int) (Manifest, error) {
	name := manifestPath(a.st.Job, seq)
	var data bytes.Buffer
	if err := a.sink.Get(ctx, name, &data); errors.Is(err, ErrNotFound) {
		msg := "is missing. The job has recorded that it wrote this chunk, and may have deleted its rows from the database"
		if !a.recorded(seq) {
			msg = "is missing. The number may be of a failed run, whose rows were not deleted, or the file was lost; " +
				"the version of tp-archiver that wrote this chunk did not record which"
		}
		return Manifest{}, &damage{name, msg, true}
	} else if err != nil {
		return Manifest{}, fmt.Errorf("read %s: %w", name, err)
	}
	var m Manifest
	if err := json.Unmarshal(data.Bytes(), &m); err != nil {
		return m, &damage{object: name, msg: "cannot be decoded: " + err.Error()}
	}
	// The object is checked too, or a manifest could stand for another chunk's
	// or another job's rows.
	ext, ok := strings.CutPrefix(m.Object, chunkPath(a.st.Job, seq)+".")
	switch {
	case m.Job != a.st.Job || m.Seq != seq:
		return m, &damage{object: name, msg: fmt.Sprintf("belongs to another chunk: %d of job %q", m.Seq, m.Job)}
	case !ok || strings.Contains(ext, "/") || ext == "manifest.json":
		return m, &damage{object: name, msg: fmt.Sprintf("names a file that is not this chunk's: %q", m.Object)}
	case m.Rows < 1 || m.Bytes < 1 || len(m.SHA256) != sha256.Size*2:
		return m, &damage{object: name, msg: "lacks the number of rows, the size or the checksum"}
	}
	return m, nil
}

// object copies the file of a chunk to w and compares it with the manifest. If
// that fails, w holds something else than the job wrote. An error is either a
// *damage, or it means that the storage could not be read.
func (a *archive) object(ctx context.Context, m Manifest, w io.Writer) error {
	c := &counter{w: w, limit: m.Bytes}
	h := sha256.New()
	if err := a.sink.Get(ctx, m.Object, io.MultiWriter(h, c)); errors.Is(err, ErrNotFound) {
		return &damage{object: m.Object, msg: "is missing, but its manifest exists"}
	} else if err != nil {
		return fmt.Errorf("read %s: %w", m.Object, err)
	}
	if c.n != m.Bytes {
		return &damage{object: m.Object, msg: fmt.Sprintf("has %d bytes, and its manifest says %d", c.n, m.Bytes)}
	}
	if sum := hex.EncodeToString(h.Sum(nil)); sum != m.SHA256 {
		return &damage{object: m.Object, msg: fmt.Sprintf("has changed: its SHA-256 is %s, and its manifest says %s", sum, m.SHA256)}
	}
	return nil
}

// maxGap is after how many numbers in a row without a manifest no more chunks
// are expected. Every failed run can leave out a few numbers.
const maxGap = 100

// later returns the numbers of the chunks after the last one that the state
// knows of, in order.
//
// A run that dies before its checkpoint leaves at most one for each worker, and
// none of their rows were deleted. The other cause is that the state was
// deleted, or replaced by an older copy. Then these chunks can have the only
// copy of their rows. If the times prove that, the error is a *damage. Otherwise an error means that the storage could not be
// read.
func (a *archive) later(ctx context.Context) (found []int, err error) {
	for seq, gap := a.st.NextSeq, 0; gap < maxGap; seq++ {
		m, err := a.manifest(ctx, seq)
		var d *damage
		if err != nil && !errors.As(err, &d) {
			return found, fmt.Errorf("look for chunks after the last one in %s: %w", statePath(a.st.Job), err)
		}
		if d != nil && d.noManifest {
			gap++
			continue
		}
		gap = 0
		found = append(found, seq)
		if d != nil {
			continue
		}
		why := a.outdated(m)
		if why == "" {
			continue
		}
		// The job may have started again since the state was read.
		now, err := LoadState(ctx, a.sink, a.st.Job)
		if err != nil {
			return found, fmt.Errorf("load state: %w", err)
		}
		if now.NextSeq != a.st.NextSeq || !now.UpdatedAt.Equal(a.st.UpdatedAt) {
			return found, nil
		}
		return found, &damage{object: statePath(a.st.Job), msg: fmt.Sprintf("does not know of chunk %d, %s. "+
			"The chunks from %d on can have the only copy of their rows. "+
			"The job does not run before the file is correct again; the README says how to repair it", seq, why, a.st.NextSeq)}
	}
	return found, nil
}

// outdated compares the times of the state and of a chunk that it does not know
// of. If they prove that the state was deleted or replaced, it says how.
// Otherwise it returns an empty text.
func (a *archive) outdated(m Manifest) string {
	switch {
	case m.CreatedAt.IsZero():
		return ""
	case a.st.Status != StatusRunning && m.CreatedAt.After(a.st.UpdatedAt):
		// A run saves the state as running before it writes any chunk.
		return "which was written later, so it was replaced by an old copy"
	case a.st.CreatedAt != nil && m.CreatedAt.Before(*a.st.CreatedAt):
		return "which was written before the file was created, so an earlier one was deleted or lost, and the chunk numbers started at 0 again"
	}
	return ""
}

// intact reports whether a chunk has a manifest and the file that it describes.
// An error means that the storage could not be read.
func (a *archive) intact(ctx context.Context, seq int) (bool, error) {
	m, err := a.manifest(ctx, seq)
	if err == nil {
		err = a.object(ctx, m, io.Discard)
	}
	if d := (*damage)(nil); errors.As(err, &d) {
		return false, nil
	}
	return err == nil, err
}

// warnLater logs that there are chunks of which it is not known whether they
// matter.
func (a *archive) warnLater(n int, log *slog.Logger) {
	log.Warn("there are chunks after the last one in state.json, which are left out; if a run is active, or died and left no more of them than the job has workers, "+
		"none of their rows are missing from the database; otherwise state.json was deleted or replaced, and they are needed",
		"chunks", n, "after", a.st.NextSeq-1)
}

// counter counts what is written, and passes on no more than limit bytes.
type counter struct {
	w        io.Writer
	n, limit int
}

func (c *counter) Write(p []byte) (int, error) {
	pass := p[:min(len(p), max(0, c.limit-c.n))]
	c.n += len(p)
	if _, err := c.w.Write(pass); err != nil {
		return 0, err
	}
	return len(p), nil
}

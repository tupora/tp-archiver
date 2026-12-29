package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
)

// RestoreOptions configures a restore.
type RestoreOptions struct {
	Job   string
	Range Range
	// DryRun reads and checks everything but inserts nothing.
	DryRun bool
	// SkipMissing goes on when a chunk has no manifest. If the chunk had the
	// newest version of a row, an older one is then restored.
	SkipMissing bool
	Logger      *slog.Logger
}

// RestoreResult counts what a restore did.
type RestoreResult struct {
	Chunks int
	Rows   int64 // rows in those chunks
	// Inserted is how many rows were put into the table. In a dry run it is how
	// many are not there yet, and a row that was archived twice counts twice.
	Inserted int64
	// Existing is how many rows were left out because their key was in the
	// table already.
	Existing int64
	// Missing is how many chunks without a manifest were skipped.
	Missing int
}

// Restorer puts the rows of an archive back into a table.
//
// It goes from the newest chunk to the oldest and skips keys that are in the
// table already. A key can be archived twice, when a run failed or because the
// row was restored before, and it may have been edited in between. This way the
// newest version wins, and a restore that was interrupted can be run again.
//
// Every chunk is decoded from the same bytes that were compared with the
// manifest. One chunk at a time is held in memory.
type Restorer struct {
	Sink     Sink
	Target   Target
	Decoders []Decoder
	Options  RestoreOptions
}

// Run restores the chunks. It stops at the first problem. What was inserted
// until then stays in the table, and the result counts it.
func (r *Restorer) Run(ctx context.Context) (RestoreResult, error) {
	var res RestoreResult
	o := r.Options
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("job", o.Job)
	a, err := openArchive(ctx, r.Sink, o.Job)
	if err != nil {
		return res, err
	}
	first, last, err := a.limits(o.Range)
	if err != nil {
		return res, err
	}
	if a.st.Status == StatusRunning {
		log.Warn("the job is running, or its last run died; chunks that it writes from now on are not restored")
	}
	if last == a.st.NextSeq-1 && a.more(ctx) {
		log.Warn("there is a chunk after the last one in state.json, which is not restored; either a run died while writing it, "+
			"and deleted none of its rows, or state.json was deleted or replaced", "seq", a.st.NextSeq)
	}
	for seq := last; seq >= first; seq-- {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if a.unfinished[seq] {
			log.Info("chunk skipped: it had no checkpoint yet, so none of its rows were deleted", "seq", seq)
			continue
		}
		m, err := a.manifest(ctx, seq)
		var d *damage
		if errors.As(err, &d) && d.noManifest {
			if o.SkipMissing {
				log.Warn("chunk skipped; if it had newer versions of rows in older chunks, the older ones are restored", "seq", seq, "error", err)
				res.Missing++
				continue
			}
			return res, fmt.Errorf("chunk %d: %w; to restore the other chunks anyway, use -skip-missing", seq, err)
		}
		if err != nil {
			return res, fmt.Errorf("chunk %d: %w", seq, err)
		}
		chunk, err := r.read(ctx, a, m)
		if err != nil {
			return res, fmt.Errorf("chunk %d: %w", seq, err)
		}
		inserted, existing, err := r.put(ctx, chunk)
		if err != nil {
			return res, fmt.Errorf("chunk %d (%s): %w", seq, m.Object, err)
		}
		res.Chunks++
		res.Rows += int64(m.Rows)
		res.Inserted += inserted
		res.Existing += existing
		msg := "chunk restored"
		if o.DryRun {
			msg = "dry run: would restore chunk"
		}
		log.Info(msg, "seq", seq, "rows", m.Rows, "inserted", inserted, "existing", existing)
	}
	return res, nil
}

// read loads, checks and decodes a chunk.
func (r *Restorer) read(ctx context.Context, a *archive, m Manifest) (*Chunk, error) {
	ext := m.Object[len(chunkPath(m.Job, m.Seq)):]
	i := slices.IndexFunc(r.Decoders, func(d Decoder) bool { return d.Ext() == ext })
	if i < 0 {
		return nil, fmt.Errorf("%s: this version cannot read %s files", m.Object, ext)
	}
	var data bytes.Buffer
	if err := a.object(ctx, m, &data); err != nil {
		return nil, err
	}
	columns := m.Columns
	if len(columns) == 0 {
		columns = r.Target.Columns()
	}
	chunk, err := r.Decoders[i].Decode(data.Bytes(), columns)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", m.Object, err)
	}
	if chunk.Len() != m.Rows {
		return nil, fmt.Errorf("%s has %d rows, and its manifest says %d", m.Object, chunk.Len(), m.Rows)
	}
	return chunk, nil
}

func (r *Restorer) put(ctx context.Context, c *Chunk) (inserted, existing int64, err error) {
	n := int64(c.Len())
	if r.Options.DryRun {
		existing, err = r.Target.CountExisting(ctx, c)
		return n - existing, existing, err
	}
	inserted, err = r.Target.InsertChunk(ctx, c)
	return inserted, n - inserted, err
}

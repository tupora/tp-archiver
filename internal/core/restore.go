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
	// Table is the one that the rows must have been read from. If it is empty,
	// it can be any table, but only one.
	Table string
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
	if o.Range.To == -1 {
		found, err := a.later(ctx)
		if err != nil {
			return res, fmt.Errorf("%w; to restore only the chunks up to number N, use -to N", err)
		}
		if len(found) > 0 {
			a.warnLater(len(found), log)
		}
	}
	if err := r.checkTables(ctx, a, first, last); err != nil {
		return res, err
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

// checkTables makes sure that all chunks are of the same table. Otherwise rows
// of two tables would be mixed, and one of two rows with the same key would be
// left out. It goes through all manifests before anything is inserted. Other
// problems with them are reported when it is their turn.
func (r *Restorer) checkTables(ctx context.Context, a *archive, first, last int) error {
	table, from := r.Options.Table, -1
	for seq := last; seq >= first; seq-- {
		if a.unfinished[seq] {
			continue
		}
		m, err := a.manifest(ctx, seq)
		if d := (*damage)(nil); err != nil && !errors.As(err, &d) {
			return fmt.Errorf("chunk %d: %w", seq, err)
		}
		switch {
		case err != nil || m.Table == "": // an older version wrote it
		case table == "":
			table, from = m.Table, seq
		case m.Table == table:
			from = seq
		case from < 0:
			return fmt.Errorf("chunk %d has rows of table %q, and the table to restore into is %q; "+
				"if that is right, name it with -table", seq, m.Table, table)
		default:
			return fmt.Errorf("the archive has rows of more than one table: chunk %d of %q, and chunk %d of %q; "+
				"restore them one by one, the newer ones with -from %d and the older ones with -to %d, and name the table with -table",
				from, table, seq, m.Table, seq+1, seq)
		}
	}
	return nil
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
	for i, col := range chunk.Columns {
		// Not all formats keep the types. Those of the table say nothing about
		// the archive, so without the manifest's they are unknown.
		j := slices.IndexFunc(m.Columns, func(c Column) bool { return c.Name == col.Name })
		chunk.Columns[i].Type = ""
		if j >= 0 {
			chunk.Columns[i].Type = m.Columns[j].Type
		}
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

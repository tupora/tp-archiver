package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// Options configures one run of a job.
type Options struct {
	Job string
	// Table is the name of the source's table, for the manifests.
	Table     string
	Mode      Mode
	ChunkSize int
	// Workers is how many chunks are written, verified and deleted at once.
	// Zero means one. Copy mode allows only one.
	Workers int
	// Readers is how many parts of the table are read at once. Zero means one.
	// More than one needs a Splitter, and is not allowed in copy mode.
	Readers int
	// Sleep is the pause each reader makes between chunks.
	Sleep time.Duration
	// MaxLag stops new chunks from starting while replication lag is above
	// it. Zero disables.
	MaxLag time.Duration
	// MaxRunTime stops the run cleanly once exceeded. Zero disables.
	MaxRunTime time.Duration
	// DryRun reads and counts rows but writes and deletes nothing.
	DryRun bool
	Logger *slog.Logger
}

// Runner moves rows from a Source to a Sink in chunks. One or more readers
// read, and a pool of workers processes the chunks.
//
// For every chunk a worker writes the data, reads it back to verify the
// checksum, writes a manifest, saves the checkpoint, and only then deletes the
// rows. Saving before deleting matters: it retires the chunk's object name, so
// no later run can overwrite the only copy of deleted rows. A crash can leave
// a chunk archived twice, but never lost.
//
// Two runs of the same job must not overlap.
type Runner struct {
	Source  Source
	Sink    Sink // may be nil in purge mode
	Encoder Encoder
	Options Options

	log *slog.Logger
	mu  sync.Mutex // guards st, and orders writes of the checkpoint
	st  State
	// purged is how many chunks a purge has started on.
	purged int
}

// Run executes the job until the source has no more eligible rows, the
// context is cancelled, or MaxRunTime is reached.
func (r *Runner) Run(ctx context.Context) (State, error) {
	o := r.Options
	r.log = o.Logger
	if r.log == nil {
		r.log = slog.Default()
	}
	r.log = r.log.With("job", o.Job, "mode", string(o.Mode))
	r.st = State{Job: o.Job}

	if o.ChunkSize <= 0 {
		return r.st, errors.New("chunk size must be positive")
	}
	if o.Mode == ModeCopy && o.Workers > 1 {
		// Chunks finish out of order, so the resume cursor could skip one.
		return r.st, errors.New("copy mode supports only one worker")
	}
	if o.Mode == ModeCopy && o.Readers > 1 {
		// One cursor cannot describe how far several readers have got.
		return r.st, errors.New("copy mode supports only one reader")
	}
	split, ok := r.Source.(Splitter)
	if o.Readers > 1 && !ok {
		return r.st, errors.New("this source supports only one reader")
	}
	if o.Mode != ModePurge && (r.Sink == nil || r.Encoder == nil) {
		return r.st, fmt.Errorf("mode %q needs a sink and an encoder", o.Mode)
	}
	start := time.Now()
	known := false // whether there is a state
	if r.Sink != nil {
		prev, err := LoadState(ctx, r.Sink, o.Job)
		switch {
		case err == nil:
			r.st, known = prev, true
		case errors.Is(err, ErrNotFound):
			created := start.UTC()
			r.st.CreatedAt = &created
		default:
			return r.st, fmt.Errorf("load state: %w", err)
		}
	}

	if o.Mode != ModePurge {
		if err := r.keepUnknown(ctx, known); err != nil {
			return r.st, err
		}
	}

	r.st.Status = StatusRunning
	r.st.StartedAt = start.UTC()
	r.st.RunRows = 0
	r.st.LastError = ""
	r.recordUnfinished()
	if err := r.save(ctx); err != nil {
		return r.st, err
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, o.Workers))
	submit := func(seq int, chunk *Chunk) {
		g.Go(func() error { return r.process(gctx, seq, chunk) })
	}
	var status string
	var err error
	if o.Readers > 1 {
		status, err = r.readParts(gctx, split, submit, start)
	} else {
		status, err = r.loop(gctx, r.Source, submit, start)
	}
	// A worker's error cancels gctx, so it is the cause of any reader's error.
	if werr := g.Wait(); werr != nil {
		err = werr
	}
	if err != nil {
		r.st.Status = StatusFailed
		r.st.LastError = err.Error()
		// The run context may already be cancelled; still record the failure.
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if serr := r.save(sctx); serr != nil {
			r.log.Error("could not record failure", "error", serr)
		}
		return r.st, err
	}
	r.st.Status = status
	return r.st, r.save(ctx)
}

// save writes the checkpoint. Callers hold mu while workers are running.
func (r *Runner) save(ctx context.Context) error {
	if r.Sink == nil || r.Options.DryRun {
		return nil
	}
	r.st.UpdatedAt = time.Now().UTC()
	if err := SaveState(ctx, r.Sink, r.st); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	return nil
}

// readParts runs several readers, each taking the next part of the table when
// it has finished one. An error stops the other readers, but not the workers:
// they finish the chunks they were given.
func (r *Runner) readParts(ctx context.Context, src Splitter, submit func(int, *Chunk), start time.Time) (string, error) {
	var mu sync.Mutex // guards next and status
	next := src.Split(r.Options.ChunkSize)
	status := StatusCompleted
	g, ctx := errgroup.WithContext(ctx)
	for range r.Options.Readers {
		g.Go(func() error {
			for {
				mu.Lock()
				part, err := next(ctx)
				mu.Unlock()
				if err != nil {
					return fmt.Errorf("split table: %w", err)
				}
				if part == nil {
					return nil
				}
				got, err := r.loop(ctx, part, submit, start)
				if err != nil {
					return err
				}
				if got != StatusCompleted {
					mu.Lock()
					status = got
					mu.Unlock()
					return nil
				}
			}
		})
	}
	err := g.Wait()
	return status, err
}

// loop reads chunks from src until it is empty and submits them to the workers.
func (r *Runner) loop(ctx context.Context, src Reader, submit func(int, *Chunk), start time.Time) (string, error) {
	o := r.Options

	// Archive and purge remove what they process, so every run rescans from
	// the start: a row early in the order may have become eligible since the
	// last run. Copy leaves rows in place, so it must resume.
	var cursor any
	if o.Mode == ModeCopy {
		cursor = r.st.Cursor
	}

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if o.MaxRunTime > 0 && time.Since(start) >= o.MaxRunTime {
			r.log.Info("max run time reached, stopping")
			return StatusPartial, nil
		}
		if o.MaxLag > 0 {
			lag, err := r.Source.Lag(ctx)
			if err != nil {
				return "", fmt.Errorf("check replica lag: %w", err)
			}
			if lag > o.MaxLag {
				r.log.Info("replica lag too high, pausing", "lag", lag.String(), "max_lag", o.MaxLag.String())
				if err := sleep(ctx, time.Second); err != nil {
					return "", err
				}
				continue
			}
		}

		chunk, err := src.ReadChunk(ctx, cursor, o.ChunkSize)
		if err != nil {
			return "", fmt.Errorf("read chunk: %w", err)
		}
		if chunk == nil {
			return StatusCompleted, nil
		}
		cursor = chunk.Cursor
		if chunk.Len() > 0 {
			if o.DryRun {
				r.mu.Lock()
				r.st.RunRows += int64(chunk.Len())
				r.mu.Unlock()
				r.log.Info("dry run: would process chunk", "rows", chunk.Len())
			} else {
				submit(r.takeSeq(), chunk)
			}
		}
		if err := sleep(ctx, o.Sleep); err != nil {
			return "", err
		}
	}
}

// recordUnfinished makes sure that the state lists unfinished chunks from now on.
func (r *Runner) recordUnfinished() {
	if r.st.UnfinishedFrom == nil {
		// Numbers that older versions left unfinished are not known.
		from := r.st.NextSeq
		r.st.UnfinishedFrom = &from
	}
}

// keepUnknown makes sure that the run does not overwrite chunks that the state
// does not know of. Nothing has been written when it returns an error.
//
// If the state was provably deleted or replaced, it returns an error. Otherwise
// a run may have died, or the state is a copy that was made during a run, and
// nothing tells which. In the second case the chunks can have the only copy of
// their rows. So in both cases they are kept and count from now on, and the
// run goes on after them. If a run died, their rows are archived again with
// higher numbers, which win in a restore.
func (r *Runner) keepUnknown(ctx context.Context, known bool) error {
	a := &archive{sink: r.Sink, st: r.st}
	if !known {
		// A run saves the state before it writes any chunk, so one chunk is
		// enough to show that there was a state.
		for seq := range maxGap {
			_, err := a.manifest(ctx, seq)
			var d *damage
			switch {
			case errors.As(err, &d) && d.noManifest:
			case err != nil && d == nil:
				return fmt.Errorf("look for chunks of earlier runs: %w", err)
			default:
				return fmt.Errorf("%s is missing, but chunk %d exists, so the file was deleted or lost. "+
					"The run would overwrite chunks that can have the only copy of their rows; the README says how to repair this", statePath(r.st.Job), seq)
			}
		}
		return nil
	}

	found, err := a.later(ctx)
	if err != nil {
		return err
	}
	if len(found) == 0 && r.st.Status != StatusRunning {
		return nil
	}
	r.recordUnfinished()
	// The copy of a state can also list chunks as unfinished that were finished
	// after it was made.
	check := slices.Clone(r.st.Unfinished)
	if len(found) > 0 {
		for ; r.st.NextSeq <= found[len(found)-1]; r.st.NextSeq++ {
			check = append(check, r.st.NextSeq)
		}
	}
	var kept []int
	r.st.Unfinished = nil
	for _, seq := range check {
		ok, err := a.intact(ctx, seq)
		if err != nil {
			return fmt.Errorf("check chunk %d of an earlier run: %w", seq, err)
		}
		if ok {
			kept = append(kept, seq)
		} else {
			r.st.Unfinished = append(r.st.Unfinished, seq)
		}
	}
	if len(kept) > 0 {
		r.log.Warn("state.json did not know that these chunks are complete; they are kept, and some of their rows may be archived again", "chunks", kept)
	}
	return nil
}

// takeSeq returns the sequence number of the next chunk. The number counts as
// unfinished until the checkpoint that allows the chunk's rows to be deleted.
func (r *Runner) takeSeq() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Options.Mode == ModePurge {
		// A purge writes no files. If it used up the numbers of files, they
		// would later look like files that were lost.
		r.purged++
		return r.purged - 1
	}
	seq := r.st.NextSeq
	r.st.NextSeq++
	r.st.Unfinished = append(r.st.Unfinished, seq)
	return seq
}

// process takes one chunk through write, verify, checkpoint and delete.
func (r *Runner) process(ctx context.Context, seq int, chunk *Chunk) error {
	// An earlier chunk may have failed while this one was queued. Going on
	// would move the copy cursor past the failed chunk.
	if err := ctx.Err(); err != nil {
		return err
	}
	mode := r.Options.Mode
	n := int64(chunk.Len())

	if mode != ModePurge {
		if err := r.write(ctx, seq, chunk); err != nil {
			return err
		}
	}
	// NextSeq is already past seq, so this save retires the chunk's name.
	err := r.update(ctx, func(st *State) {
		if mode != ModePurge {
			st.Unfinished = slices.DeleteFunc(st.Unfinished, func(n int) bool { return n == seq })
		}
		st.Rows += n
		st.RunRows += n
		st.Cursor = chunk.Cursor
		if r.Options.Readers > 1 {
			st.Cursor = nil // other parts may have unread rows before it
		}
	})
	if err != nil {
		return err
	}

	if mode != ModeCopy {
		deleted, err := r.Source.DeleteChunk(ctx, chunk)
		if err != nil {
			return fmt.Errorf("delete chunk: %w", err)
		}
		if err := r.update(ctx, func(st *State) { st.Deleted += deleted }); err != nil {
			return err
		}
		if deleted != n {
			r.log.Warn("some rows were changed, or referred to by a new row, after they were read and were not deleted", "read", n, "deleted", deleted)
		}
	}
	r.log.Info("chunk done", "seq", seq, "rows", n)
	return nil
}

func (r *Runner) update(ctx context.Context, change func(*State)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	change(&r.st)
	return r.save(ctx)
}

// write stores a chunk and its manifest, verifying the stored bytes.
//
// It lets go of the chunk's rows once they are encoded, and compares checksums
// without loading the stored file, so that a worker holds one copy of the data
// for most of the time.
func (r *Runner) write(ctx context.Context, seq int, chunk *Chunk) error {
	data, err := r.Encoder.Encode(chunk)
	if err != nil {
		return fmt.Errorf("encode chunk: %w", err)
	}
	chunk.Rows = nil
	size, h := len(data), sha256.New()
	h.Write(data)
	sum := hex.EncodeToString(h.Sum(nil))
	object := chunkPath(r.Options.Job, seq) + r.Encoder.Ext()

	if err := r.Sink.Put(ctx, object, data); err != nil {
		return fmt.Errorf("write %s: %w", object, err)
	}
	h.Reset()
	if err := r.Sink.Get(ctx, object, h); err != nil {
		return fmt.Errorf("verify %s: %w", object, err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return fmt.Errorf("verify %s: checksum mismatch (wrote %s, read %s)", object, sum, got)
	}

	manifest, err := json.MarshalIndent(Manifest{
		Job:       r.Options.Job,
		Seq:       seq,
		Object:    object,
		Table:     r.Options.Table,
		Rows:      len(chunk.Keys),
		Bytes:     size,
		SHA256:    sum,
		FirstKey:  chunk.Keys[0],
		LastKey:   chunk.Keys[len(chunk.Keys)-1],
		CreatedAt: time.Now().UTC(),
		Columns:   chunk.Columns,
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := r.Sink.Put(ctx, manifestPath(r.Options.Job, seq), manifest); err != nil {
		return fmt.Errorf("write manifest for %s: %w", object, err)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

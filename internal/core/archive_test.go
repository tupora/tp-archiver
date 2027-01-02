package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
)

// dyingSink fails every write from one on, like a process that was killed.
type dyingSink struct {
	core.Sink
	mu   sync.Mutex
	left int
}

func (d *dyingSink) Put(ctx context.Context, name string, data []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.left == 0 {
		return errors.New("the process was killed")
	}
	d.left--
	return d.Sink.Put(ctx, name, data)
}

// memTarget is a table with the column id.
type memTarget struct {
	keys map[int64]bool
	// failAt makes the insert with this number fail, counting from 1.
	failAt, inserts int
}

func (m *memTarget) Columns() []core.Column { return []core.Column{{Name: "id", Kind: core.KindInt}} }
func (m *memTarget) Close() error           { return nil }

func (m *memTarget) CountExisting(_ context.Context, c *core.Chunk) (n int64, _ error) {
	for _, row := range c.Rows {
		if m.keys[row[0].(int64)] {
			n++
		}
	}
	return n, nil
}

func (m *memTarget) InsertChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	if m.inserts++; m.inserts == m.failAt {
		return 0, errors.New("connection lost")
	}
	existing, _ := m.CountExisting(ctx, c)
	for _, row := range c.Rows {
		m.keys[row[0].(int64)] = true
	}
	return int64(c.Len()) - existing, nil
}

func restorer(sink core.Sink, target core.Target) *core.Restorer {
	return &core.Restorer{Sink: sink, Target: target, Decoders: []core.Decoder{format.JSONL{}},
		Options: core.RestoreOptions{Job: "job", Range: core.All, Logger: slog.New(slog.DiscardHandler)}}
}

// verify returns the result and the log.
func verify(t *testing.T, sink core.Sink, r core.Range) (core.VerifyResult, string, error) {
	t.Helper()
	var log bytes.Buffer
	res, err := core.Verify(context.Background(), sink, "job", r, slog.New(slog.NewTextHandler(&log, nil)))
	return res, log.String(), err
}

// newArchive runs a job that writes chunks of 10 rows.
func newArchive(t *testing.T, rows int) (sink core.Sink, dir string) {
	t.Helper()
	sink, dir = newSink(t)
	if _, err := runner(newMemSource(rows), sink, core.ModeArchive).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	return sink, filepath.Join(dir, "job")
}

func object(dir string, seq int) string {
	return filepath.Join(dir, fmt.Sprintf("chunk-%08d.jsonl", seq))
}
func manifest(dir string, seq int) string {
	return filepath.Join(dir, fmt.Sprintf("chunk-%08d.manifest.json", seq))
}

// edit changes a JSON file.
func edit(t *testing.T, path string, change func(map[string]any)) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	change(m)
	if data, err = json.Marshal(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Wherever a run fails or dies, every row must still be in the source or in the
// chunks that count. The archive must pass for good right after it and after
// the next run, although files are missing, and a file that is lost later must
// still be found.
func TestFailedRunsLeaveSoundArchive(t *testing.T) {
	ctx := context.Background()
	failures := map[string]func(core.Sink, int) core.Sink{
		"fails": func(s core.Sink, n int) core.Sink { return &flakySink{Sink: s, failOn: n + 1} },
		"dies":  func(s core.Sink, n int) core.Sink { return &dyingSink{Sink: s, left: n} },
	}
	check := func(t *testing.T, what string, sink core.Sink, src *memSource) {
		t.Helper()
		if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 {
			t.Fatalf("%s: verify: %+v, %v\n%s", what, res, err, log)
		}
		target := &memTarget{keys: map[int64]bool{}}
		if _, err := restorer(sink, target).Run(ctx); err != nil {
			t.Fatalf("%s: restore: %v", what, err)
		}
		for _, k := range src.keys {
			target.keys[k] = true
		}
		if len(target.keys) != 95 {
			t.Fatalf("%s: %d of 95 rows are in the source or the archive", what, len(target.keys))
		}
	}
	var gaps atomic.Int64
	t.Cleanup(func() {
		if gaps.Load() == 0 {
			t.Error("no failure left a gap, so this test shows nothing")
		}
	})
	for i, su := range setups {
		for name, fail := range failures {
			t.Run(fmt.Sprintf("%+v %s", su, name), func(t *testing.T) {
				t.Parallel()
				for n := 1; n <= 30; n++ {
					what := fmt.Sprintf("after %d writes", n)
					sink, dir := newSink(t)
					src := newMemSource(95)
					if _, err := su.runner(src, fail(sink, n), core.ModeArchive).Run(ctx); err == nil {
						t.Fatalf("%s: expected an error", what)
					}
					check(t, what, sink, src)
					if _, err := otherSetup(i).runner(src, sink, core.ModeArchive).Run(ctx); err != nil {
						t.Fatal(err)
					}
					check(t, what+", next run", sink, src)

					st, err := core.LoadState(ctx, sink, "job")
					if err != nil {
						t.Fatal(err)
					}
					gaps.Add(int64(len(st.Unfinished)))
					lost := n % st.NextSeq
					for slices.Contains(st.Unfinished, lost) {
						lost = (lost + 1) % st.NextSeq
					}
					if err := os.Remove(manifest(filepath.Join(dir, "job"), lost)); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
					if res, _, err := verify(t, sink, core.All); err != nil || res.Problems != 1 {
						t.Fatalf("%s: chunk %d was lost: %+v, %v", what, lost, res, err)
					}
				}
			})
		}
	}
}

// Every kind of damage is found, and one does not hide another.
func TestVerifyFindsAllDamage(t *testing.T) {
	sink, dir := newArchive(t, 100)
	if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 || res.Chunks != 10 || res.Rows != 100 || res.Bytes == 0 {
		t.Fatalf("%+v, %v\n%s", res, err, log)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Remove(object(dir, 0)))
	must(os.Remove(manifest(dir, 1)))
	data, err := os.ReadFile(object(dir, 2))
	must(err)
	must(os.WriteFile(object(dir, 2), data[:len(data)/2], 0o600))
	data, err = os.ReadFile(object(dir, 3))
	must(err)
	data[7] ^= 1
	must(os.WriteFile(object(dir, 3), data, 0o600))
	must(os.WriteFile(manifest(dir, 4), []byte(`{"job":`), 0o600))
	must(os.Rename(manifest(dir, 5), manifest(dir, 4)+".old"))
	data, err = os.ReadFile(manifest(dir, 6))
	must(err)
	must(os.WriteFile(manifest(dir, 5), data, 0o600))
	edit(t, manifest(dir, 7), func(m map[string]any) { m["object"] = "other/chunk-00000007.jsonl" })
	edit(t, manifest(dir, 8), func(m map[string]any) { delete(m, "sha256") })

	res, log, err := verify(t, sink, core.All)
	if err != nil || res.Problems != 8 || res.Chunks != 2 || res.Rows != 20 {
		t.Errorf("%+v, %v", res, err)
	}
	for seq, want := range []string{
		"chunk-00000000.jsonl is missing, but its manifest exists",
		"chunk-00000001.manifest.json is missing",
		"chunk-00000002.jsonl has 50 bytes",
		"chunk-00000003.jsonl has changed",
		"chunk-00000004.manifest.json cannot be decoded",
		"chunk-00000005.manifest.json belongs to another chunk",
		"chunk-00000006", // intact
		"names a file that is not this chunk's",
		"chunk-00000008.manifest.json lacks",
	} {
		if seq == 6 {
			if strings.Contains(log, want+".") {
				t.Errorf("chunk 6 is intact, but the log has it:\n%s", log)
			}
			continue
		}
		if !strings.Contains(log, want) {
			t.Errorf("chunk %d: %q is not in the log:\n%s", seq, want, log)
		}
		// A restore stops at the same problems, before it inserts anything.
		target := &memTarget{keys: map[int64]bool{}}
		r := restorer(sink, target)
		r.Options.Range = core.Range{From: seq, To: seq}
		if _, err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), want) || len(target.keys) != 0 {
			t.Errorf("restore of chunk %d: %v, %d rows inserted", seq, err, len(target.keys))
		}
	}
}

func TestVerifyRange(t *testing.T) {
	sink, dir := newArchive(t, 50)
	if err := os.Remove(object(dir, 1)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		r        core.Range
		chunks   int
		problems int
		err      string
	}{
		{core.All, 4, 1, ""},
		{core.Range{From: 2, To: -1}, 3, 0, ""},
		{core.Range{From: 0, To: 1}, 1, 1, ""},
		{core.Range{From: 4, To: 4}, 1, 0, ""},
		{core.Range{From: 4, To: 5}, 0, 0, "chunk 5 does not exist"},
		{core.Range{From: 9, To: -1}, 0, 0, "chunk 9 does not exist"},
		{core.Range{From: 3, To: 2}, 0, 0, "invalid range"},
		{core.Range{From: -1, To: 2}, 0, 0, "invalid range"},
	} {
		res, _, err := verify(t, sink, tc.r)
		if res.Chunks != tc.chunks || res.Problems != tc.problems || (err == nil) != (tc.err == "") ||
			err != nil && !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%+v: %+v, %v", tc.r, res, err)
		}
	}
}

// States of older versions do not say which numbers were left unused. A missing
// manifest is then a problem that may be harmless.
func TestVerifyOldState(t *testing.T) {
	forget := func(t *testing.T, dir string, rows int) {
		edit(t, filepath.Join(dir, "state.json"), func(m map[string]any) {
			delete(m, "unfinished")
			delete(m, "unfinished_from")
			m["rows"] = rows
		})
	}
	t.Run("intact", func(t *testing.T) {
		sink, dir := newArchive(t, 50)
		forget(t, dir, 50)
		if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 {
			t.Errorf("%+v, %v\n%s", res, err, log)
		}
	})
	for name, tc := range map[string]struct {
		rows int
		want string
	}{
		"rows missing": {50, "rows are probably missing"},
		"failed run":   {40, "no rows are lost; this cannot be proven"},
	} {
		t.Run(name, func(t *testing.T) {
			sink, dir := newArchive(t, 50)
			forget(t, dir, tc.rows)
			if err := os.Remove(manifest(dir, 2)); err != nil {
				t.Fatal(err)
			}
			res, log, err := verify(t, sink, core.All)
			if err != nil || res.Problems != 1 || !strings.Contains(log, tc.want) || !strings.Contains(log, "did not record which") {
				t.Errorf("%+v, %v\n%s", res, err, log)
			}
			// The next run starts to record them, but knows nothing about the old ones.
			if _, err := runner(newMemSource(20), sink, core.ModeArchive).Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(manifest(dir, 6)); err != nil {
				t.Fatal(err)
			}
			_, log, _ = verify(t, sink, core.All)
			if !strings.Contains(log, "chunk-00000002.manifest.json is missing. The number may be of a failed run") ||
				!strings.Contains(log, "chunk-00000006.manifest.json is missing. The job has recorded") {
				t.Errorf("old and new gaps are not told apart:\n%s", log)
			}
		})
	}
}

// A purge that shares its name with an archive must not make the archive look
// incomplete.
func TestPurgeLeavesNoGaps(t *testing.T) {
	ctx := context.Background()
	sink, _ := newArchive(t, 50)
	for _, mode := range []core.Mode{core.ModePurge, core.ModeArchive} {
		st, err := runner(newMemSource(30), sink, mode).Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Unfinished) > 0 || mode == core.ModePurge && st.NextSeq != 5 {
			t.Errorf("the %s used numbers up: %+v", mode, st)
		}
	}
	res, log, err := verify(t, sink, core.All)
	if err != nil || res.Problems != 0 || res.Chunks != 8 {
		t.Errorf("%+v, %v\n%s", res, err, log)
	}
}

// deniedSink cannot read some objects.
type deniedSink struct {
	core.Sink
	denied string
	reads  int
}

func (d *deniedSink) Get(ctx context.Context, name string, w io.Writer) error {
	if strings.Contains(name, d.denied) {
		d.reads++
		return errors.New("access denied")
	}
	return d.Sink.Get(ctx, name, w)
}

// Storage that cannot be read says nothing about the archive.
func TestReadErrorsAreNotDamage(t *testing.T) {
	sink, _ := newArchive(t, 100)
	one := &deniedSink{Sink: sink, denied: "00000002.jsonl"}
	res, log, err := verify(t, one, core.All)
	if err != nil || res.Problems != 1 || res.Chunks != 9 || !strings.Contains(log, "could not be checked") || strings.Contains(log, "missing") {
		t.Errorf("%+v, %v\n%s", res, err, log)
	}
	all := &deniedSink{Sink: sink, denied: "chunk"}
	res, log, err = verify(t, all, core.All)
	if err == nil || !strings.Contains(err.Error(), "chunks 3 to 9 were not checked: ") || strings.Contains(log, "missing") || all.reads != 3 {
		t.Errorf("%+v, %v, %d reads\n%s", res, err, all.reads, log)
	}
	r := restorer(&deniedSink{Sink: sink, denied: "manifest"}, &memTarget{keys: map[int64]bool{}})
	r.Options.SkipMissing = true // which is only for files that do not exist
	if _, err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "access denied") {
		t.Errorf("restore: %v", err)
	}
}

func TestNoState(t *testing.T) {
	sink, _ := newSink(t)
	if _, _, err := verify(t, sink, core.All); err == nil || !strings.Contains(err.Error(), "has never run") {
		t.Errorf("verify: %v", err)
	}
	if _, err := restorer(sink, &memTarget{}).Run(context.Background()); err == nil || !strings.Contains(err.Error(), "has never run") {
		t.Errorf("restore: %v", err)
	}
}

// If state.json was deleted, older versions started a new one at 0 and overwrote
// chunks. The files after the last one are the trace of that.
func TestReplacedStateIsNoticed(t *testing.T) {
	sink, dir := newArchive(t, 50)
	state := filepath.Join(dir, "state.json")
	edit(t, state, func(m map[string]any) {
		m["next_seq"] = 2
		m["created_at"] = m["updated_at"]
	})
	staleState(t, sink, "does not know of chunk 2, which was written before the file was created")

	// Older versions did not record when the file was created, so this can also
	// be a run that died.
	edit(t, state, func(m map[string]any) { delete(m, "created_at") })
	unclearState(t, sink, 2, 3)
}

// staleState checks that verify and restore refuse an archive because of its
// state, and that single chunks can still be restored.
func staleState(t *testing.T, sink core.Sink, want string) {
	t.Helper()
	if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 1 || !strings.Contains(log, want) {
		t.Errorf("verify: %+v, %v\n%s", res, err, log)
	}
	target := &memTarget{keys: map[int64]bool{}}
	r := restorer(sink, target)
	if _, err := r.Run(context.Background()); err == nil || !strings.Contains(err.Error(), want) || len(target.keys) != 0 {
		t.Errorf("restore: %v, %d rows inserted", err, len(target.keys))
	}
	r.Options.Range = core.Range{From: 0, To: 0}
	if _, err := r.Run(context.Background()); err != nil || len(target.keys) != 10 {
		t.Errorf("restore of chunk 0: %v, %d rows inserted", err, len(target.keys))
	}
}

// unclearState checks that verify and restore go on, but warn.
func unclearState(t *testing.T, sink core.Sink, known, later int) {
	t.Helper()
	want := fmt.Sprintf("chunks=%d after=%d", later, known-1)
	res, log, err := verify(t, sink, core.All)
	if err != nil || res.Problems != 0 || res.Chunks != known || !strings.Contains(log, want) {
		t.Errorf("verify: %+v, %v, want %q\n%s", res, err, want, log)
	}
	var out bytes.Buffer
	r := restorer(sink, &memTarget{keys: map[int64]bool{}})
	r.Options.Logger = slog.New(slog.NewTextHandler(&out, nil))
	if res, err := r.Run(context.Background()); err != nil || res.Chunks != known || !strings.Contains(out.String(), want) {
		t.Errorf("restore: %+v, %v, want %q\n%s", res, err, want, out.String())
	}
}

// startingSink returns another state the first time, as if a run started right
// after that.
type startingSink struct {
	core.Sink
	first []byte
}

func (s *startingSink) Get(ctx context.Context, name string, w io.Writer) error {
	if first := s.first; first != nil && name == "job/state.json" {
		s.first = nil
		_, err := w.Write(first)
		return err
	}
	return s.Sink.Get(ctx, name, w)
}

// An old copy of state.json does not know of the newest chunks, which can have
// the only copy of their rows. The first numbers after the copy's last one are of
// a failed run, so they have no manifests.
func TestOldStateIsNoticed(t *testing.T) {
	ctx := context.Background()
	sink, dir := newArchive(t, 20)
	state := filepath.Join(dir, "state.json")
	old, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner(newMemSource(30), &flakySink{Sink: sink, failOn: 3}, core.ModeArchive).Run(ctx); err == nil {
		t.Fatal("expected an error")
	}
	if st, err := runner(newMemSource(30), sink, core.ModeArchive).Run(ctx); err != nil || !slices.Equal(st.Unfinished, []int{2, 3}) {
		t.Fatalf("%+v, %v", st, err)
	}
	if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 || res.Chunks != 5 {
		t.Fatalf("%+v, %v\n%s", res, err, log)
	}
	if res, _, err := verify(t, &startingSink{sink, old}, core.All); err != nil || res.Problems != 0 {
		t.Errorf("a run that starts during verify is not a problem: %+v, %v", res, err)
	}

	if err := os.WriteFile(state, old, 0o600); err != nil {
		t.Fatal(err)
	}
	staleState(t, sink, "does not know of chunk 4, which was written later")

	// If the copy is of an active run, a run that died looks the same.
	edit(t, state, func(m map[string]any) { m["status"] = core.StatusRunning })
	unclearState(t, sink, 2, 3)

	// Storage that cannot be read must not hide it.
	denied := &deniedSink{Sink: sink, denied: "00000002.manifest"}
	if _, _, err := verify(t, denied, core.All); err == nil || !strings.Contains(err.Error(), "look for chunks after the last one") {
		t.Errorf("verify: %v", err)
	}

	// What the README says about repairing it.
	edit(t, state, func(m map[string]any) {
		m["next_seq"] = 7
		m["status"] = core.StatusCompleted
		delete(m, "unfinished_from")
		delete(m, "unfinished")
	})
	if res, log, _ := verify(t, sink, core.All); res.Chunks != 5 || res.Problems != 2 || !strings.Contains(log, "00000002.manifest.json is missing. The number may be of a failed run") {
		t.Errorf("repaired: %+v\n%s", res, log)
	}
}

// A copy of state.json that was made during a run lists the chunks that were being
// written then. They were finished later, so the repair in the README has to
// remove that list, or restore leaves out their rows.
func TestRepairOfStateCopiedDuringRun(t *testing.T) {
	sink, dir := newArchive(t, 50)
	state := filepath.Join(dir, "state.json")
	edit(t, state, func(m map[string]any) {
		m["status"] = core.StatusRunning
		m["next_seq"] = 3
		m["unfinished"] = []int{1, 2}
	})
	unfinishedLeftOut := &memTarget{keys: map[int64]bool{}}
	if _, err := restorer(sink, unfinishedLeftOut).Run(context.Background()); err != nil || len(unfinishedLeftOut.keys) != 10 {
		t.Fatalf("before the repair: %v, %d rows", err, len(unfinishedLeftOut.keys))
	}

	// What the README says about repairing it.
	edit(t, state, func(m map[string]any) {
		m["next_seq"] = 5
		delete(m, "unfinished_from")
		delete(m, "unfinished")
	})
	if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 || res.Chunks != 5 {
		t.Errorf("verify: %+v, %v\n%s", res, err, log)
	}
	target := &memTarget{keys: map[int64]bool{}}
	if _, err := restorer(sink, target).Run(context.Background()); err != nil || len(target.keys) != 50 {
		t.Errorf("restore: %v, %d of 50 rows", err, len(target.keys))
	}
}

// refused checks that a run stops before it writes or deletes anything.
func refused(t *testing.T, sink core.Sink, dir, want string) {
	t.Helper()
	before := files(t, dir)
	for _, mode := range []core.Mode{core.ModeArchive, core.ModeCopy} {
		src := newMemSource(30)
		if _, err := runner(src, sink, mode).Run(context.Background()); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", mode, err, want)
		}
		if len(src.keys) != 30 {
			t.Errorf("%s: %d of 30 rows are left in the source", mode, len(src.keys))
		}
	}
	if !maps.Equal(before, files(t, dir)) {
		t.Error("the run changed files")
	}
}

// files returns the contents of a folder.
func files(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]string{}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		m[e.Name()] = string(data)
	}
	return m
}

func TestRunRefusesOutdatedState(t *testing.T) {
	ctx := context.Background()
	sink, dir := newArchive(t, 20)
	state := filepath.Join(dir, "state.json")
	old, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner(newMemSource(30), sink, core.ModeArchive).Run(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(state, old, 0o600); err != nil {
		t.Fatal(err)
	}
	refused(t, sink, dir, "does not know of chunk 2, which was written later")

	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	// The first chunks can be of a failed run.
	if err := os.Remove(manifest(dir, 0)); err != nil {
		t.Fatal(err)
	}
	refused(t, sink, dir, "job/state.json is missing, but chunk 1 exists")

	denied := &deniedSink{Sink: sink, denied: "00000000.manifest"}
	refused(t, denied, dir, "look for chunks of earlier runs")

	// What the README says about a file that is missing.
	if err := os.WriteFile(state, []byte(`{"job": "job", "next_seq": 5}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st, err := runner(newMemSource(30), sink, core.ModeArchive).Run(ctx); err != nil || st.NextSeq != 8 {
		t.Errorf("repaired: %+v, %v", st, err)
	}
}

// A copy of the state that was made during a run looks like the state of a run
// that died. The next run must go on, and must not overwrite the chunks that it
// does not know of, or leave them out of a restore.
func TestRunKeepsChunksItDoesNotKnow(t *testing.T) {
	ctx := context.Background()
	sink, dir := newArchive(t, 50)
	edit(t, filepath.Join(dir, "state.json"), func(m map[string]any) {
		m["status"] = core.StatusRunning
		m["next_seq"] = 3
		m["unfinished"] = []int{1, 2}
	})
	// Chunk 3 was not finished.
	if err := os.Remove(manifest(dir, 3)); err != nil {
		t.Fatal(err)
	}
	before := files(t, dir)

	src := newMemSource(60)
	src.keys = src.keys[50:]
	st, err := runner(src, sink, core.ModeArchive).Run(ctx)
	if err != nil || st.NextSeq != 6 || !slices.Equal(st.Unfinished, []int{3}) {
		t.Fatalf("%+v, %v", st, err)
	}
	after := files(t, dir)
	for name, data := range before {
		if name != "state.json" && after[name] != data {
			t.Errorf("%s was overwritten", name)
		}
	}
	target := &memTarget{keys: map[int64]bool{}}
	if _, err := restorer(sink, target).Run(ctx); err != nil || len(target.keys) != 50 {
		t.Errorf("restore: %v, %d of 50 rows", err, len(target.keys))
	}
	if res, log, err := verify(t, sink, core.All); err != nil || res.Problems != 0 {
		t.Errorf("verify: %+v, %v\n%s", res, err, log)
	}
}

// Chunks of two tables must not be mixed, because their keys can be the same.
func TestRestoreOneTable(t *testing.T) {
	ctx := context.Background()
	sink, dir := newSink(t)
	for _, table := range []string{"", "a", "b"} {
		r := runner(newMemSource(20), sink, core.ModeArchive)
		r.Options.Table = table
		if _, err := r.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		table  string
		r      core.Range
		chunks int
		want   string
	}{
		{"", core.All, 0, `chunk 4 of "b", and chunk 3 of "a"; restore them one by one, the newer ones with -from 4 and the older ones with -to 3`},
		{"b", core.All, 0, `chunk 4 of "b", and chunk 3 of "a"`},
		{"a", core.All, 0, `chunk 5 has rows of table "b", and the table to restore into is "a"`},
		{"", core.Range{From: 4, To: -1}, 2, ""},
		{"b", core.Range{From: 4, To: -1}, 2, ""},
		{"", core.Range{From: 0, To: 3}, 4, ""}, // it is not known which table the first two are of
		{"b", core.Range{From: 0, To: 3}, 0, `rows of table "a"`},
		{"b", core.Range{From: 0, To: 1}, 2, ""},
	} {
		target := &memTarget{keys: map[int64]bool{}}
		r := restorer(sink, target)
		r.Options.Table, r.Options.Range = tc.table, tc.r
		res, err := r.Run(ctx)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) || res.Chunks != tc.chunks {
			t.Errorf("%+v: %+v, %v", tc, res, err)
		}
		if err != nil && len(target.keys) != 0 {
			t.Errorf("%+v: %d rows were inserted before the error", tc, len(target.keys))
		}
	}
	// The check does not hide other problems, nor stop at those to be skipped.
	if err := os.Remove(manifest(filepath.Join(dir, "job"), 5)); err != nil {
		t.Fatal(err)
	}
	r := restorer(sink, &memTarget{keys: map[int64]bool{}})
	r.Options.Range = core.Range{From: 4, To: -1}
	if _, err := r.Run(ctx); err == nil || !strings.Contains(err.Error(), "is missing") {
		t.Errorf("missing manifest: %v", err)
	}
}

func TestRestore(t *testing.T) {
	ctx := context.Background()
	sink, dir := newArchive(t, 95)
	target := &memTarget{keys: map[int64]bool{95: true}, failAt: 4}

	r := restorer(sink, target)
	r.Options.DryRun = true
	if res, err := r.Run(ctx); err != nil || res.Inserted != 94 || res.Existing != 1 || len(target.keys) != 1 {
		t.Fatalf("dry run: %+v, %v, %d rows in the table", res, err, len(target.keys))
	}
	r.Options.DryRun = false
	res, err := r.Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "chunk 6 (job/chunk-00000006.jsonl)") || res.Chunks != 3 || len(target.keys) != 25 {
		t.Fatalf("interrupted: %+v, %v, %d rows in the table", res, err, len(target.keys))
	}
	if res, err = r.Run(ctx); err != nil || res.Inserted != 70 || res.Existing != 25 || len(target.keys) != 95 {
		t.Fatalf("again: %+v, %v, %d rows in the table", res, err, len(target.keys))
	}

	target.keys = map[int64]bool{}
	r.Options.Range = core.Range{From: 1, To: 2}
	if res, err = r.Run(ctx); err != nil || res.Chunks != 2 || len(target.keys) != 20 || !target.keys[11] || !target.keys[30] {
		t.Fatalf("range: %+v, %v, %v", res, err, target.keys)
	}

	// The error for a missing manifest names the option to go on.
	r.Options.Range = core.All
	target.keys = map[int64]bool{}
	if err := os.Remove(manifest(dir, 3)); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Run(ctx); err == nil || !strings.Contains(err.Error(), "-skip-missing") {
		t.Fatalf("missing manifest: %v", err)
	}
	r.Options.SkipMissing = true
	if res, err = r.Run(ctx); err != nil || res.Missing != 1 || len(target.keys) != 85 {
		t.Fatalf("missing manifest skipped: %+v, %v, %d rows", res, err, len(target.keys))
	}
	if err := os.Remove(object(dir, 4)); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Run(ctx); err == nil || !strings.Contains(err.Error(), "chunk-00000004.jsonl is missing") {
		t.Fatalf("only missing manifests may be skipped: %v", err)
	}
}

// TestRestoreChecksContents covers what a checksum cannot find.
func TestRestoreChecksContents(t *testing.T) {
	run := func(change func(map[string]any)) error {
		sink, dir := newArchive(t, 10)
		edit(t, manifest(dir, 0), change)
		_, err := restorer(sink, &memTarget{keys: map[int64]bool{}}).Run(context.Background())
		return err
	}
	if err := run(func(m map[string]any) { m["rows"] = 11 }); err == nil || !strings.Contains(err.Error(), "has 10 rows, and its manifest says 11") {
		t.Errorf("wrong number of rows: %v", err)
	}
	if err := run(func(m map[string]any) { m["object"] = "job/chunk-00000000.csv" }); err == nil || !strings.Contains(err.Error(), "cannot read .csv") {
		t.Errorf("unknown format: %v", err)
	}
	// The manifest has the kinds of the columns. An older one has not, and the
	// table's are used.
	if err := run(func(m map[string]any) { m["columns"] = []any{map[string]any{"name": "id", "kind": "bytes"}} }); err == nil || !strings.Contains(err.Error(), "kind bytes") {
		t.Errorf("kinds of the manifest: %v", err)
	}
	if err := run(func(m map[string]any) { m["columns"] = []any{map[string]any{"name": "id", "kind": "new"}} }); err == nil || !strings.Contains(err.Error(), "unknown kind") {
		t.Errorf("kind of a newer version: %v", err)
	}
	if err := run(func(m map[string]any) { delete(m, "columns") }); err != nil {
		t.Errorf("no kinds: %v", err)
	}
}

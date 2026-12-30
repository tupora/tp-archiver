package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// resetConfig writes a config with one job per name, all in the given mode and sharing a sink, and
// returns its path.
func resetConfig(t *testing.T, dir, mode string, names ...string) string {
	t.Helper()
	if len(names) == 0 {
		names = []string{"copied"}
	}
	var jobs strings.Builder
	for _, name := range names {
		jobs.WriteString("  - name: " + name + "\n    mode: " + mode + "\n" +
			"    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}\n" +
			"    sink: {driver: local, path: \"" + filepath.ToSlash(filepath.Join(dir, "sink")) + "\"}\n")
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("jobs:\n"+jobs.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func sinkFor(t *testing.T, dir string) core.Sink {
	t.Helper()
	sink, err := local.New(filepath.Join(dir, "sink"))
	if err != nil {
		t.Fatal(err)
	}
	return sink
}

// savedState puts a partly copied job in the sink: it read up to a position and wrote chunk 7.
func savedState(t *testing.T, dir string) core.State {
	t.Helper()
	return saveState(t, dir, core.State{Job: "copied", Status: core.StatusPartial, Cursor: 42, NextSeq: 7, Rows: 900})
}

func saveState(t *testing.T, dir string, st core.State) core.State {
	t.Helper()
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now()
	}
	if err := core.SaveState(context.Background(), sinkFor(t, dir), st); err != nil {
		t.Fatal(err)
	}
	return st
}

func loadSaved(t *testing.T, dir, job string) core.State {
	t.Helper()
	st, err := core.LoadState(context.Background(), sinkFor(t, dir), job)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// withStdin replaces the reader the confirmation comes from for the duration of a test.
func withStdin(t *testing.T, r io.Reader) {
	t.Helper()
	previous := stdin
	stdin = r
	t.Cleanup(func() { stdin = previous })
}

// The point of the command: the cursor goes, the chunk numbers and the totals stay, so the next
// run reads the table again and cannot overwrite the chunks already archived.
func TestResetClearsTheCursorAndKeepsTheChunkNumbers(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes", "copied"}, &out, &out); code != 0 {
		t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
	}
	st := loadSaved(t, dir, "copied")
	if st.Cursor != nil {
		t.Errorf("cursor is %v, want null", st.Cursor)
	}
	if st.NextSeq != 7 {
		t.Errorf("next_seq is %d, want 7", st.NextSeq)
	}
	if st.Rows != 900 {
		t.Errorf("rows is %d, want 900", st.Rows)
	}
	if !strings.Contains(out.String(), "chunk 7") {
		t.Errorf("the output does not say what the next run writes:\n%s", out.String())
	}
}

// Only a copy job resumes from its cursor, so any other mode is refused rather than reset.
func TestResetRefusesAJobThatDoesNotCopy(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "archive")
	savedState(t, dir)

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes", "copied"}, &out, &out); code != 1 {
		t.Fatalf("exit code %d, want 1:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "only a copy job") {
		t.Errorf("the refusal does not say why:\n%s", out.String())
	}
	if st := loadSaved(t, dir, "copied"); st.Cursor == nil {
		t.Error("the cursor was cleared for a job that does not copy")
	}
}

// Without a job name, reset would take every copy job in the config and copy every table again.
func TestResetNeedsAJobName(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes"}, &out, &out); code != 2 {
		t.Fatalf("exit code %d, want 2:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "needs a job name") {
		t.Errorf("the refusal does not say why:\n%s", out.String())
	}
	if st := loadSaved(t, dir, "copied"); st.Cursor == nil {
		t.Error("the cursor was cleared without a job name")
	}
}

// A run keeps its own state in memory and writes it back at its next checkpoint, so a reset during
// a run would be undone and the rows it was meant to pick up would be skipped.
func TestResetRefusesARunningJob(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	saveState(t, dir, core.State{Job: "copied", Status: core.StatusRunning, Cursor: 42, NextSeq: 7, Rows: 900})

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes", "copied"}, &out, &out); code != 1 {
		t.Fatalf("exit code %d, want 1:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "in progress") {
		t.Errorf("the refusal does not say why:\n%s", out.String())
	}
	// A run that was killed leaves the same status, so the refusal names the way out.
	for _, want := range []string{"-force", "killed"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the refusal does not mention %q:\n%s", want, out.String())
		}
	}
	if st := loadSaved(t, dir, "copied"); st.Cursor == nil {
		t.Error("the cursor was cleared while a run was in progress")
	}
}

// A run that was killed never changes the status, so -force resets the job anyway. The chunk
// numbers and the totals stay, so the next run cannot overwrite the chunks already archived.
func TestResetForcesARunningJob(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	saveState(t, dir, core.State{Job: "copied", Status: core.StatusRunning, Cursor: 42, NextSeq: 7, Rows: 900})

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes", "-force", "copied"}, &out, &out); code != 0 {
		t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "killed") {
		t.Errorf("the output does not say why the override was needed:\n%s", out.String())
	}
	st := loadSaved(t, dir, "copied")
	if st.Cursor != nil {
		t.Errorf("cursor is %v, want null", st.Cursor)
	}
	if st.NextSeq != 7 {
		t.Errorf("next_seq is %d, want 7", st.NextSeq)
	}
	if st.Rows != 900 {
		t.Errorf("rows is %d, want 900", st.Rows)
	}
	if st.Status != core.StatusRunning {
		t.Errorf("status is %q, want it left as the run left it", st.Status)
	}
}

// Ctrl-C at the question must stop the command without touching the state.
func TestResetStopsAtCtrlC(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	withStdin(t, strings.NewReader("y\n"))

	var out bytes.Buffer
	if code := run(ctx, []string{"reset", "-config", path, "copied"}, &out, &out); code != 1 {
		t.Fatalf("exit code %d, want 1:\n%s", code, out.String())
	}
	if st := loadSaved(t, dir, "copied"); st.Cursor == nil {
		t.Error("the cursor was cleared after the context was cancelled")
	}
}

// readingState saves a newer state the first time it is read, as a run finishing during the
// question would.
type readingState struct {
	t    *testing.T
	dir  string
	read bool
}

func (r *readingState) Read(p []byte) (int, error) {
	if !r.read {
		r.read = true
		saveState(r.t, r.dir, core.State{Job: "copied", Status: core.StatusCompleted, Cursor: 43, NextSeq: 9, Rows: 1200})
	}
	return strings.NewReader("y\n").Read(p)
}

// The state is read again after the answer: writing back the copy read before the question would
// lower next_seq and let the next run overwrite chunks that are already archived.
func TestResetRefusesWhenTheJobChangedWhileAsking(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")
	savedState(t, dir)
	withStdin(t, &readingState{t: t, dir: dir})

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "copied"}, &out, &out); code != 1 {
		t.Fatalf("exit code %d, want 1:\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "changed while the question was open") {
		t.Errorf("the refusal does not say why:\n%s", out.String())
	}
	st := loadSaved(t, dir, "copied")
	if st.NextSeq != 9 {
		t.Errorf("next_seq is %d, want the newer 9", st.NextSeq)
	}
}

// One reader for the whole command: a scanner per job would read ahead and swallow the answer
// meant for the job after it.
func TestResetAnswersReachEveryJob(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy", "one", "two")
	saveState(t, dir, core.State{Job: "one", Status: core.StatusPartial, Cursor: 1, NextSeq: 3})
	saveState(t, dir, core.State{Job: "two", Status: core.StatusPartial, Cursor: 2, NextSeq: 4})
	withStdin(t, strings.NewReader("y\ny\n"))

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "one", "two"}, &out, &out); code != 0 {
		t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
	}
	for _, job := range []string{"one", "two"} {
		if st := loadSaved(t, dir, job); st.Cursor != nil {
			t.Errorf("%s: cursor is %v, want null", job, st.Cursor)
		}
	}
}

// Without -yes nothing changes until the question is answered, and only y or yes answer it.
func TestResetAsksBeforeItClearsTheCursor(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy")

	for _, tc := range []struct {
		answer string
		want   bool
	}{
		{"n\n", false},
		{"\n", false},
		{"yes\n", true},
	} {
		t.Run(tc.answer, func(t *testing.T) {
			savedState(t, dir) // each case starts from a job that still has its cursor
			withStdin(t, strings.NewReader(tc.answer))

			var out bytes.Buffer
			if code := run(context.Background(), []string{"reset", "-config", path, "copied"}, &out, &out); code != 0 {
				t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
			}
			if !strings.Contains(out.String(), "Reset it?") {
				t.Errorf("the command does not ask:\n%s", out.String())
			}
			cleared := loadSaved(t, dir, "copied").Cursor == nil
			if cleared != tc.want {
				t.Errorf("cursor cleared: %v, want %v (answer %q)", cleared, tc.want, tc.answer)
			}
		})
	}
}

// A job whose storage was copied or renamed must not write over the state of the job named inside
// the file it holds.
func TestResetWritesOnlyTheNamedJobsState(t *testing.T) {
	dir := t.TempDir()
	path := resetConfig(t, dir, "copy", "a", "b")
	saveState(t, dir, core.State{Job: "a", Status: core.StatusPartial, Cursor: 5, NextSeq: 6})
	// b holds a copy of a's storage: the state file inside b says "a".
	copied, err := os.ReadFile(filepath.Join(dir, "sink", "a", "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "sink", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sink", "b", "state.json"), copied, 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if code := run(context.Background(), []string{"reset", "-config", path, "-yes", "b"}, &out, &out); code != 0 {
		t.Fatalf("exit code %d, want 0:\n%s", code, out.String())
	}
	if st := loadSaved(t, dir, "a"); st.Cursor == nil {
		t.Error("a's state was overwritten by a reset of b")
	}
}

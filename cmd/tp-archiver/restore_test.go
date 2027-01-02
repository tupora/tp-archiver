package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// writeConfig writes a config whose jobs all store files in a new directory.
func writeConfig(t *testing.T, jobs string) (path, dir string) {
	t.Helper()
	dir = t.TempDir()
	path = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("jobs:"+strings.ReplaceAll(jobs, "DIR", filepath.ToSlash(dir))), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, dir
}

type cliCase struct {
	name string
	args []string
	code int
	want string
}

func (tc cliCase) run(t *testing.T) {
	t.Helper()
	var out bytes.Buffer
	if code := run(context.Background(), tc.args, &out, &out); code != tc.code {
		t.Errorf("%s: exit code %d, want %d", tc.name, code, tc.code)
	}
	if !strings.Contains(out.String(), tc.want) {
		t.Errorf("%s: output is missing %q:\n%s", tc.name, tc.want, out.String())
	}
}

// TestVerifyAndRestoreCLI needs no database. TestExactRestoreCommand in the
// mysql package runs the commands with one.
func TestVerifyAndRestoreCLI(t *testing.T) {
	path, dir := writeConfig(t, `
  - name: empty
    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}
    sink: {driver: local, path: "DIR"}
  - name: purge
    mode: purge
    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}
`)
	never := cliCase{"verify a job that never ran", []string{"verify", "-config", path}, 1, "has never run"}
	never.run(t)
	sink, err := local.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	from := 0
	st := core.State{Job: "empty", Status: core.StatusCompleted, UnfinishedFrom: &from}
	if err := core.SaveState(context.Background(), sink, st); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []cliCase{
		{"verify all jobs", []string{"verify", "-config", path}, 0, `"msg":"nothing to verify","job":"purge"`},
		{"verify a job without chunks", []string{"verify", "-config", path, "empty"}, 0, `"chunks_intact":0`},
		{"verify a purge", []string{"verify", "-config", path, "purge"}, 1, "without keeping a copy"},
		{"verify a range of all jobs", []string{"verify", "-config", path, "-from", "1"}, 2, "name of one job"},
		{"verify chunks that do not exist", []string{"verify", "-config", path, "-to", "3", "empty"}, 1, "no chunks yet"},
		{"restore a purge", []string{"restore", "-config", path, "purge"}, 1, "without keeping a copy"},
		{"restore nothing", []string{"restore", "-config", path}, 2, "name of one job"},
		{"restore two jobs", []string{"restore", "-config", path, "empty", "purge"}, 2, "name of one job"},
		{"restore an unknown job", []string{"restore", "-config", path, "nope"}, 2, `job "nope"`},
		{"restore without a DSN", []string{"restore", "-config", path, "empty"}, 1, "TP_TEST_UNSET is not set"},
		{"options after the job", []string{"restore", "-config", path, "empty", "-dry-run"}, 2, "-dry-run"},
	} {
		tc.run(t)
	}

	st.NextSeq = 2
	if err := core.SaveState(context.Background(), sink, st); err != nil {
		t.Fatal(err)
	}
	lost := cliCase{"verify an archive without its files", []string{"verify", "-config", path, "empty"}, 1, `"problems":2`}
	lost.run(t)
}

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/config"
	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// Only a purge with order_by reads just the keys, and only with one worker does
// it load rows ahead of the deletes.
func TestMySQLConfig(t *testing.T) {
	for _, tc := range []struct {
		mode, orderBy string
		workers       int
		keys, load    bool
	}{
		{"purge", "at", 1, true, true},
		{"purge", "at", 2, true, false},
		{"purge", "", 1, false, false},
		{"archive", "at", 1, false, false},
		{"copy", "", 1, false, false},
	} {
		c := mysqlConfig(config.Job{Mode: tc.mode, Workers: tc.workers, Source: config.Source{OrderBy: tc.orderBy}}, "", "")
		if c.KeysOnly != tc.keys || c.LoadRows != tc.load {
			t.Errorf("%+v: got KeysOnly %v and LoadRows %v", tc, c.KeysOnly, c.LoadRows)
		}
	}
}

func TestCLI(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	cfg := strings.ReplaceAll(`
jobs:
  - name: done
    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}
    sink: {driver: local, path: "DIR"}
  - name: fresh
    source: {driver: mysql, dsn_env: TP_TEST_UNSET, table: t, key: id}
    sink: {driver: local, path: "DIR"}
`, "DIR", filepath.ToSlash(dir))
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	sink, err := local.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.SaveState(context.Background(), sink, core.State{Job: "done", Status: core.StatusCompleted, Rows: 1234}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		code int
		want []string
	}{
		{"no command", nil, 2, []string{"Usage:"}},
		{"help", []string{"help"}, 0, []string{"Usage:"}},
		{"unknown command", []string{"nope"}, 2, []string{`unknown command "nope"`}},
		{"unknown flag", []string{"run", "-nope"}, 2, []string{"-nope"}},
		{"missing config", []string{"validate", "-config", path + "x"}, 2, []string{"config.yamlx"}},
		{"validate", []string{"validate", "-config", path}, 0, []string{"2 job(s)"}},
		{"unknown job", []string{"run", "-config", path, "nope"}, 2, []string{`job "nope"`}},
		{"missing DSN", []string{"run", "-config", path, "done"}, 1, []string{"TP_TEST_UNSET is not set"}},
		{"status", []string{"status", "-config", path}, 0, []string{"1234", "completed", "never run"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if code := run(context.Background(), tc.args, &out, &out); code != tc.code {
				t.Errorf("exit code %d, want %d", code, tc.code)
			}
			for _, want := range tc.want {
				if !strings.Contains(out.String(), want) {
					t.Errorf("output is missing %q:\n%s", want, out.String())
				}
			}
		})
	}
}

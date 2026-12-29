package main

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/tupora/tp-archiver/internal/config"
	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/sink/local"
)

// TestDSNInPlaceOfVariableNameIsNotRepeated checks every command that loads the
// config when someone writes a DSN where the name of a variable belongs.
func TestDSNInPlaceOfVariableNameIsNotRepeated(t *testing.T) {
	const dsn = "root:FAKE@tcp(127.0.0.1:1)/db"
	t.Setenv("TP_TEST_DSN", dsn)
	// Nothing here should get as far as using the context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for setting, names := range map[string]string{
		"source.dsn_env":         `dsn_env: "` + dsn + `"`,
		"source.replica_dsn_env": `dsn_env: TP_TEST_DSN, replica_dsn_env: "` + dsn + `"`,
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		cfg := `
jobs:
  - name: bad
    source: {driver: mysql, ` + names + `, table: t, key: id}
    sink: {driver: local, path: "` + filepath.ToSlash(dir) + `"}
`
		if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, cmd := range []string{"validate", "run", "status", "tui"} {
			t.Run(setting+" "+cmd, func(t *testing.T) {
				var out bytes.Buffer
				if code := run(ctx, []string{cmd, "-config", path}, &out, &out); code != 2 {
					t.Errorf("exit code %d, want 2", code)
				}
				if !strings.Contains(out.String(), setting+" must be") {
					t.Errorf("the error does not name %s:\n%s", setting, out.String())
				}
				if strings.Contains(out.String(), "FAKE") {
					t.Errorf("the password is repeated:\n%s", out.String())
				}
			})
		}
	}
}

// TestMySQLConfig checks that only a purge with order_by reads just the keys. An
// archive that did so would store no other columns and then delete the rows. Only
// with one worker does such a purge load rows ahead of the deletes.
func TestMySQLConfig(t *testing.T) {
	for _, tc := range []struct {
		mode, orderBy       string
		workers             int
		keys, load, deletes bool
	}{
		{"purge", "at", 1, true, true, true},
		{"purge", "at", 2, true, false, true},
		{"purge", "", 1, false, false, true},
		{"archive", "at", 1, false, false, true},
		{"archive", "", 1, false, false, true},
		{"copy", "at", 1, false, false, false}, // the config refuses this one, too
		{"copy", "", 1, false, false, false},
	} {
		c := mysqlConfig(config.Job{Mode: tc.mode, Workers: tc.workers, MaxChunkMB: 16, Source: config.Source{OrderBy: tc.orderBy}}, "", "")
		if c.KeysOnly != tc.keys || c.LoadRows != tc.load || c.Deletes != tc.deletes || c.Purge != (tc.mode == "purge") || c.MaxChunkBytes != 16<<20 {
			t.Errorf("%+v: got KeysOnly %v, LoadRows %v, Deletes %v, Purge %v, MaxChunkBytes %d", tc, c.KeysOnly, c.LoadRows, c.Deletes, c.Purge, c.MaxChunkBytes)
		}
	}
}

// TestForeignKeysSetting checks that only ignore turns the checks off.
func TestForeignKeysSetting(t *testing.T) {
	for setting, ignore := range map[string]bool{"": false, "keep": false, "ignore": true} {
		if c := mysqlConfig(config.Job{Source: config.Source{ForeignKeys: setting}}, "", ""); c.IgnoreForeignKeys != ignore {
			t.Errorf("%q: got %v", setting, c.IgnoreForeignKeys)
		}
	}
}

// TestVersionOf checks that a release build prints its tag, and that "go install"
// prints the version it was asked for.
func TestVersionOf(t *testing.T) {
	module := func(v string) *debug.BuildInfo {
		return &debug.BuildInfo{Main: debug.Module{Version: v}}
	}
	for _, tc := range []struct {
		name, set string
		info      *debug.BuildInfo
		want      string
	}{
		{"release build", "v0.1.0", module("v0.0.0-20260101000000-abcdefabcdef+dirty"), "v0.1.0"},
		{"go install", "dev", module("v0.1.0"), "v0.1.0"},
		{"go run", "dev", module("(devel)"), "dev"},
		{"no module version", "dev", module(""), "dev"},
		{"no build info", "dev", nil, "dev"},
	} {
		if got := versionOf(tc.set, tc.info); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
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
		{"version", []string{"version"}, 0, []string{"dev"}},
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

// TestMalformedDSNIsNotRepeated checks that no part of a malformed DSN reaches
// the log, the files next to the archive, or the status that the TUI also shows.
func TestMalformedDSNIsNotRepeated(t *testing.T) {
	t.Setenv("TP_TEST_BAD_DSN", "root:FAKE1/FAKE2@tcp(127.0.0.1:1)")
	path := filepath.Join(t.TempDir(), "config.yaml")
	dir := t.TempDir()
	cfg := `
jobs:
  - name: bad
    source: {driver: mysql, dsn_env: TP_TEST_BAD_DSN, table: t, key: id}
    sink: {driver: local, path: "` + filepath.ToSlash(dir) + `"}
`
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := run(context.Background(), []string{"run", "-config", path}, &out, &out); code != 1 {
		t.Errorf("run: exit code %d, want 1", code)
	}
	if !strings.Contains(out.String(), "job failed") {
		t.Errorf("the failure is not logged:\n%s", out.String())
	}
	if code := run(context.Background(), []string{"status", "-config", path}, &out, &out); code != 0 {
		t.Errorf("status: exit code %d, want 0", code)
	}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		out.Write(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "FAKE") {
		t.Errorf("part of the password is repeated:\n%s", out.String())
	}
}

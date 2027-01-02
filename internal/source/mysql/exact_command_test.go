package mysql

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestExactRestoreCommand archives, verifies and restores with the program
// itself. It is in this package because tests in different packages run at the
// same time, and some of these change or count things on the whole server.
func TestExactRestoreCommand(t *testing.T) {
	rt := newRestoreTest(t, "id INT PRIMARY KEY, v VARCHAR(20)")
	rt.exec("INSERT INTO tp_test_exact VALUES (1, 'old'), (2, 'old'), (3, 'old'), (4, 'new')")
	rt.exec("DROP TABLE IF EXISTS tp_test_other")
	rt.exec("CREATE TABLE tp_test_other LIKE tp_test_exact")
	defer rt.exec("DROP TABLE tp_test_other")

	dir := t.TempDir()
	program, config := filepath.Join(dir, "tp-archiver"), filepath.Join(dir, "config.yaml")
	if out, err := exec.Command("go", "build", "-o", program, "github.com/tupora/tp-archiver/cmd/tp-archiver").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if err := os.WriteFile(config, []byte(`
jobs:
  - name: cli
    chunk_size: 2
    source: {driver: mysql, dsn_env: TP_TEST_MYSQL_DSN, table: tp_test_exact, key: id, where: "v = 'old'"}
    sink: {driver: local, path: "`+filepath.ToSlash(dir)+`"}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	// run checks the output, the exit code, and the numbers of rows after it.
	run := func(want string, code, rows, other int, command string, args ...string) {
		t.Helper()
		cmd := exec.Command(program, append([]string{command, "-config", config}, args...)...)
		out, _ := cmd.CombinedOutput()
		if cmd.ProcessState.ExitCode() != code || !strings.Contains(string(out), want) {
			t.Errorf("%s %s: exit code %d, want %d, and output with %q:\n%s", command, args, cmd.ProcessState.ExitCode(), code, want, out)
		}
		if n, m := rt.count("tp_test_exact"), rt.count("tp_test_other"); n != rows || m != other {
			t.Errorf("%s %s: the tables have %d and %d rows, want %d and %d", command, args, n, m, rows, other)
		}
	}
	run(`"rows":3`, 0, 1, 0, "run")
	run(`"chunks_intact":2`, 0, 1, 0, "verify")
	run(`"inserted":3`, 0, 1, 0, "restore", "-dry-run", "cli")
	run(`"inserted":1`, 0, 1, 1, "restore", "-table", "tp_test_other", "-from", "1", "cli")
	run("archives and deletes the rows again", 0, 4, 1, "restore", "cli")
	if err := os.Truncate(filepath.Join(dir, "cli", "chunk-00000001.parquet"), 5); err != nil {
		t.Fatal(err)
	}
	run("chunk-00000001.parquet has 5 bytes", 1, 4, 1, "verify", "cli")
	run("chunk-00000001.parquet has 5 bytes", 1, 4, 1, "restore", "cli")

	// The job goes on with another table, whose rows have the same keys.
	text, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "cli", "state.json")
	old, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, []byte(strings.Replace(string(text), "tp_test_exact", "tp_test_other", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	rt.exec("INSERT INTO tp_test_other VALUES (9, 'new')") // MySQL 5.7 keeps the highest key
	run(`"rows":1`, 0, 4, 1, "run")
	run("more than one table", 1, 4, 1, "restore", "cli")
	run("more than one table", 1, 4, 1, "restore", "-table", "tp_test_exact", "cli")
	run(`the table to restore into is \"tp_test_other\"`, 1, 4, 1, "restore", "-to", "0", "cli")
	run(`"existing":2`, 0, 4, 1, "restore", "-table", "tp_test_exact", "-to", "0", "cli")
	run(`"inserted":1`, 0, 4, 2, "restore", "-from", "2", "cli")

	// An old copy of state.json does not know of chunk 2.
	if err := os.WriteFile(state, old, 0o600); err != nil {
		t.Fatal(err)
	}
	run("does not know of chunk 2", 1, 4, 2, "verify", "cli")
	run("does not know of chunk 2", 1, 4, 2, "restore", "cli")
}

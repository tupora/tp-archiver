package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const valid = `
jobs:
  - name: orders
    sleep: 250ms
    source:
      driver: mysql
      dsn_env: TP_MYSQL_DSN
      table: orders
      key: id
    sink:
      driver: local
      path: /archive
`

func TestParseAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	j := cfg.Jobs[0]
	if j.Mode != "archive" || j.Format != "parquet" || j.ChunkSize != 1000 || j.MaxChunkMB != 16 || j.Workers != 1 || j.Readers != 1 ||
		time.Duration(j.Sleep) != 250*time.Millisecond {
		t.Fatalf("unexpected job: %+v", j)
	}
}

func TestParseRejectsBadConfig(t *testing.T) {
	noSink := strings.Split(valid, "    sink:")[0]
	cases := map[string]struct{ yaml, want string }{
		"unknown field":  {strings.Replace(valid, "sleep:", "sleeep:", 1), "sleeep"},
		"bad duration":   {strings.Replace(valid, "250ms", "soon", 1), "invalid duration"},
		"bad mode":       {valid + "    mode: move\n", "mode"},
		"missing sink":   {noSink, "sink is required"},
		"unknown driver": {strings.Replace(valid, "driver: mysql", "driver: oracle", 1), "not supported"},
		"lag, no source": {valid + "    max_lag: 5s\n", "replica_dsn_env"},
		"copy workers":   {valid + "    mode: copy\n    workers: 2\n", "one worker"},
		"copy readers":   {valid + "    mode: copy\n    readers: 2\n", "one reader"},
		"many readers":   {valid + "    readers: 33\n", "readers must be"},
		"huge chunks":    {valid + "    max_chunk_mb: 1025\n", "max_chunk_mb must be"},
		"copy order_by":  {strings.Replace(valid, "key: id", "key: id\n      order_by: at", 1) + "    mode: copy\n", "order_by"},
		"no jobs":        {"jobs: []\n", "no jobs"},
		"duplicate name": {valid + strings.TrimPrefix(valid, "\njobs:\n"), "more than once"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
	if _, err := Parse([]byte(noSink + "    mode: purge\n")); err != nil {
		t.Fatalf("purge without a sink should be valid: %v", err)
	}
}

func TestExampleConfigIsValid(t *testing.T) {
	if _, err := Load(filepath.Join("..", "..", "examples", "config.yaml")); err != nil {
		t.Fatal(err)
	}
}

func TestSelect(t *testing.T) {
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Select([]string{"nope"}); err == nil {
		t.Fatal("expected an error for an unknown job")
	}
	if jobs, err := cfg.Select([]string{"orders"}); err != nil || len(jobs) != 1 {
		t.Fatalf("got %v, %v", jobs, err)
	}
}

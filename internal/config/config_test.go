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
		j.Source.ForeignKeys != "keep" ||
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
		"foreign keys":   {strings.Replace(valid, "key: id", "key: id\n      foreign_keys: off", 1), "foreign_keys must be keep or ignore"},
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

func TestEnvironmentVariableNames(t *testing.T) {
	for name, ok := range map[string]bool{
		"TP_MYSQL_DSN": true,
		"_dsn2":        true,
		"mysql-dsn":    true, // Kubernetes allows dashes and dots
		"mysql.dsn":    true,
		"2DSN":         false,
		"TP MYSQL":     false,
		"$TP_DSN":      false,
		"A=B":          false,
		`"TP_DSN\n"`:   false,
		"u:p@tcp(h)/d": false,
		"u@unix(s)/d":  false,
		"/":            false,
	} {
		for _, setting := range []string{"dsn_env", "replica_dsn_env"} {
			y := strings.Replace(valid, "dsn_env: TP_MYSQL_DSN", "dsn_env: "+name, 1)
			if setting == "replica_dsn_env" {
				y = strings.Replace(valid, "TP_MYSQL_DSN", "TP_MYSQL_DSN\n      replica_dsn_env: "+name, 1)
			}
			_, err := Parse([]byte(y))
			if ok && err != nil {
				t.Errorf("%s %s: %v", setting, name, err)
			}
			if !ok && (err == nil || !strings.Contains(err.Error(), "source."+setting+" must be")) {
				t.Errorf("%s %s: got %v, want it refused", setting, name, err)
			}
		}
	}
}

// TestErrorsDoNotRepeatValues puts a DSN in places where it can end up by
// mistake. FAKE is its password.
func TestErrorsDoNotRepeatValues(t *testing.T) {
	const dsn = "u:FAKE@tcp(h:1)/db"
	const env = "dsn_env: TP_MYSQL_DSN"
	replace := func(old, new string) string { return strings.Replace(valid, old, new, 1) }
	cases := map[string]struct{ yaml, want string }{
		"dsn_env":         {replace("TP_MYSQL_DSN", dsn), "source.dsn_env must be"},
		"replica_dsn_env": {replace(env, env+"\n      replica_dsn_env: "+dsn), "source.replica_dsn_env must be"},
		"name":            {replace("orders", dsn), "name must be"},
		"mode":            {valid + "    mode: " + dsn + "\n", "mode must be"},
		"format":          {valid + "    format: " + dsn + "\n", "format must be"},
		"source driver":   {replace("driver: mysql", "driver: "+dsn), "source.driver is not supported"},
		"sink driver":     {replace("driver: local", "driver: "+dsn), "sink.driver is not supported"},
		"duration":        {replace("250ms", dsn), "line 4: invalid duration"},
		"number":          {valid + "    workers: " + dsn + "\n", "line 13: cannot unmarshal !!str into int"},
		"whole source":    {"jobs:\n  - source: " + dsn + "\n", "line 2: cannot unmarshal !!str into config.Source"},
		"no space":        {"jobs:\n  - source: {dsn_env:" + dsn + ", table: t}\n", "line 2: field (name hidden) not found"},
		"key":             {replace(env, dsn+": x"), "line 7: field (name hidden) not found"},
		"key, two lines":  {replace(env, `"x\n`+dsn+`": x`), "line 7: field (name hidden) not found"},
		"key, twice":      {replace(env, dsn+": x\n      "+dsn+": x"), "line 8: mapping key (name hidden) already defined at line 7"},
		"field, twice":    {replace(env, env+"\n      "+env), `line 8: mapping key "dsn_env" already defined at line 7`},
		"alias":           {replace("TP_MYSQL_DSN", "*FAKE"), "unknown anchor referenced"},
		"tag":             {replace("TP_MYSQL_DSN", "!!int "+dsn), "cannot decode !!str as a !!int"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want an error containing %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "FAK") {
				t.Errorf("part of the password is repeated: %v", err)
			}
		})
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

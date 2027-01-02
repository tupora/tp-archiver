// Package config loads and validates the YAML job file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config is the top level of the job file.
type Config struct {
	Jobs []Job `yaml:"jobs"`
}

// Job is one archiving task against one table.
type Job struct {
	Name      string `yaml:"name"`
	Mode      string `yaml:"mode"`
	Source    Source `yaml:"source"`
	Sink      *Sink  `yaml:"sink"`
	Format    string `yaml:"format"`
	ChunkSize int    `yaml:"chunk_size"`
	// MaxChunkMB ends a chunk early when its rows take this much memory.
	MaxChunkMB int      `yaml:"max_chunk_mb"`
	Workers    int      `yaml:"workers"`
	Readers    int      `yaml:"readers"`
	Sleep      Duration `yaml:"sleep"`
	MaxLag     Duration `yaml:"max_lag"`
	MaxRunTime Duration `yaml:"max_run_time"`
}

// Source selects the table and rows. Connection strings are never written in
// the file: dsn_env names the environment variable that holds one.
type Source struct {
	Driver        string `yaml:"driver"`
	DSNEnv        string `yaml:"dsn_env"`
	ReplicaDSNEnv string `yaml:"replica_dsn_env"`
	Table         string `yaml:"table"`
	Key           string `yaml:"key"`
	Where         string `yaml:"where"`
	// OrderBy walks this indexed column instead of the key.
	OrderBy string `yaml:"order_by"`
	// ScanWindow bounds how many keys one query scans when OrderBy is unset.
	ScanWindow int `yaml:"scan_window"`
	// ForeignKeys is keep, to leave rows that others refer to through a foreign
	// key, or ignore, to delete them too.
	ForeignKeys string `yaml:"foreign_keys"`
}

// Sink selects where archived rows go. Path applies to the local driver, the
// other fields to s3.
type Sink struct {
	Driver   string `yaml:"driver"`
	Path     string `yaml:"path"`
	Bucket   string `yaml:"bucket"`
	Prefix   string `yaml:"prefix"`
	Region   string `yaml:"region"`
	Endpoint string `yaml:"endpoint"`
	Insecure bool   `yaml:"insecure"`
}

// Duration is a time.Duration written as a string such as "250ms" or "1h".
type Duration time.Duration

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil || v < 0 {
		return fmt.Errorf("line %d: invalid duration, use a value such as 250ms or 1h", n.Line)
	}
	*d = Duration(v)
	return nil
}

// Load reads, defaults and validates a job file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse is Load for in-memory YAML.
func Parse(data []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", hideValues(err))
	}
	for i := range cfg.Jobs {
		j := &cfg.Jobs[i]
		if j.Mode == "" {
			j.Mode = "archive"
		}
		if j.Format == "" {
			j.Format = "parquet"
		}
		if j.ChunkSize == 0 {
			j.ChunkSize = 1000
		}
		if j.MaxChunkMB == 0 {
			j.MaxChunkMB = 16
		}
		if j.Workers == 0 {
			j.Workers = 1
		}
		if j.Readers == 0 {
			j.Readers = 1
		}
		if j.Source.ForeignKeys == "" {
			j.Source.ForeignKeys = "keep"
		}
		if j.Source.ScanWindow == 0 && j.Source.OrderBy == "" {
			j.Source.ScanWindow = 50000
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

var (
	nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

	// envRE also allows the dashes and dots that Kubernetes accepts in names. A
	// DSN never matches, because it always contains a slash.
	envRE = regexp.MustCompile(`^[A-Za-z_.-][A-Za-z0-9_.-]*$`)

	// These match the parts of YAML errors that repeat the file.
	yamlKeyRE    = regexp.MustCompile(`(?s)(field |mapping key )(.*)( not found in type | already defined at )`)
	yamlPlainRE  = regexp.MustCompile(`^"?[A-Za-z0-9_-]+"?$`)
	yamlValueRE  = regexp.MustCompile(`(?s)(cannot (?:unmarshal|decode))( !![a-z]+)?.* (into|as a) `)
	yamlAnchorRE = regexp.MustCompile(`(?s)anchor '.*'`)
)

const envRule = "must be the name of an environment variable, not a connection string: " +
	"letters, digits, '_', '-' or '.', not starting with a digit"

// hideValues removes what a YAML error repeats from the file, which can be a
// misplaced connection string. Names that look like settings stay, to help
// find typos.
func hideValues(err error) error {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		return errors.New(hideText(err.Error()))
	}
	lines := make([]string, len(te.Errors))
	for i, s := range te.Errors {
		lines[i] = hideText(s)
	}
	return &yaml.TypeError{Errors: lines}
}

func hideText(s string) string {
	if m := yamlKeyRE.FindStringSubmatch(s); m != nil {
		if yamlPlainRE.MatchString(m[2]) {
			return s
		}
		return yamlKeyRE.ReplaceAllString(s, "${1}(name hidden)${3}")
	}
	s = yamlValueRE.ReplaceAllString(s, "${1}${2} ${3} ")
	return yamlAnchorRE.ReplaceAllString(s, "anchor")
}

// validate reports every problem. Its errors name the setting but do not repeat
// the value, which can be a misplaced connection string.
func (c *Config) validate() error {
	if len(c.Jobs) == 0 {
		return errors.New("config: no jobs defined")
	}
	var errs []error
	seen := map[string]bool{}
	for i, j := range c.Jobs {
		label := fmt.Sprintf("job %d", i+1)
		if nameRE.MatchString(j.Name) {
			label += " (" + j.Name + ")"
		}
		check := func(ok bool, format string, a ...any) {
			if !ok {
				errs = append(errs, fmt.Errorf("%s: %s", label, fmt.Sprintf(format, a...)))
			}
		}
		check(nameRE.MatchString(j.Name), "name must be lowercase letters, digits, '-' or '_'")
		check(!seen[j.Name], "name is used more than once")
		seen[j.Name] = true

		check(j.Mode == "archive" || j.Mode == "copy" || j.Mode == "purge",
			"mode must be archive, copy or purge")
		check(j.Format == "parquet" || j.Format == "jsonl" || j.Format == "jsonl.gz",
			"format must be parquet, jsonl or jsonl.gz")
		// MySQL allows at most 65535 placeholders in one statement.
		check(j.ChunkSize >= 1 && j.ChunkSize <= 50000, "chunk_size must be between 1 and 50000")
		check(j.MaxChunkMB >= 1 && j.MaxChunkMB <= 1024, "max_chunk_mb must be between 1 and 1024")

		check(j.Workers >= 1 && j.Workers <= 32, "workers must be between 1 and 32")
		check(j.Readers >= 1 && j.Readers <= 32, "readers must be between 1 and 32")
		// Copy resumes from a saved cursor, so rows must be finished in an
		// order in which nothing can later appear behind it.
		check(j.Mode != "copy" || j.Workers == 1, "copy mode supports only one worker")
		check(j.Mode != "copy" || j.Readers == 1, "copy mode supports only one reader")
		check(j.Mode != "copy" || j.Source.OrderBy == "", "source.order_by cannot be used in copy mode")
		check(j.Source.OrderBy == "" || j.Source.ScanWindow == 0,
			"source.scan_window has no effect with source.order_by")
		check(j.Source.ScanWindow >= 0, "source.scan_window must be positive")

		check(j.Source.Driver == "mysql", "source.driver is not supported (available: mysql)")
		check(j.Source.DSNEnv != "", "source.dsn_env is required")
		check(j.Source.DSNEnv == "" || envRE.MatchString(j.Source.DSNEnv), "source.dsn_env %s", envRule)
		check(j.Source.ReplicaDSNEnv == "" || envRE.MatchString(j.Source.ReplicaDSNEnv), "source.replica_dsn_env %s", envRule)
		check(j.Source.Table != "", "source.table is required")
		check(j.Source.Key != "", "source.key is required")
		check(j.Source.ForeignKeys == "keep" || j.Source.ForeignKeys == "ignore", "source.foreign_keys must be keep or ignore")
		check(j.MaxLag == 0 || j.Source.ReplicaDSNEnv != "", "max_lag needs source.replica_dsn_env")

		if j.Sink == nil {
			check(j.Mode == "purge", "sink is required unless mode is purge")
			continue
		}
		switch j.Sink.Driver {
		case "local":
			check(j.Sink.Path != "", "sink.path is required")
		case "s3":
			check(j.Sink.Bucket != "", "sink.bucket is required")
		default:
			check(false, "sink.driver is not supported (available: local, s3)")
		}
	}
	return errors.Join(errs...)
}

// Select returns the named jobs, or every job when no names are given.
func (c *Config) Select(names []string) ([]Job, error) {
	if len(names) == 0 {
		return c.Jobs, nil
	}
	byName := map[string]Job{}
	for _, j := range c.Jobs {
		byName[j.Name] = j
	}
	var out []Job
	for _, n := range names {
		j, ok := byName[n]
		if !ok {
			return nil, fmt.Errorf("job %q is not defined in the config", n)
		}
		out = append(out, j)
	}
	return out, nil
}

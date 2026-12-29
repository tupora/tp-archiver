// Command tp-archiver moves old database rows to cheaper storage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/tupora/tp-archiver/internal/config"
	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/sink/local"
	"github.com/tupora/tp-archiver/internal/sink/s3"
	"github.com/tupora/tp-archiver/internal/source/mysql"
	"github.com/tupora/tp-archiver/internal/tui"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// versionOf returns set, the version given at build time. "go install ...@v1.2.3"
// gives none, but Go records the module's version in the binary.
func versionOf(set string, info *debug.BuildInfo) string {
	if set != "dev" || info == nil || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return set
	}
	return info.Main.Version
}

const usage = `tp-archiver moves old database rows to cheaper storage.

Usage:
  tp-archiver run      [-config FILE] [-dry-run] [JOB...]   run jobs once and exit
  tp-archiver validate [-config FILE]                       check the config file
  tp-archiver status   [-config FILE] [JOB...]              print the state of jobs
  tp-archiver tui      [-config FILE] [-every 2s] [JOB...]  open the dashboard
  tp-archiver version

With no JOB, every job in the config is selected.
Exit codes: 0 success, 1 a job or command failed, 2 bad usage or config.
`

func main() {
	limitMemory()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	path := fs.String("config", "tp-archiver.yaml", "")

	var dryRun *bool
	var every *time.Duration
	switch cmd {
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	case "version":
		info, _ := debug.ReadBuildInfo()
		fmt.Fprintln(stdout, versionOf(version, info))
		return 0
	case "run":
		dryRun = fs.Bool("dry-run", false, "")
	case "tui":
		every = fs.Duration("every", 2*time.Second, "")
	case "validate", "status":
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", cmd, usage)
		return 2
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	jobs, err := cfg.Select(fs.Args())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}

	switch cmd {
	case "validate":
		fmt.Fprintf(stdout, "%s is valid: %d job(s)\n", *path, len(jobs))
	case "run":
		log := slog.New(slog.NewJSONHandler(stderr, nil))
		failed := false
		for _, j := range jobs {
			st, err := runJob(ctx, j, *dryRun, log)
			if err != nil {
				log.Error("job failed", "job", j.Name, "error", err)
				failed = true
				continue
			}
			log.Info("job finished", "job", j.Name, "status", st.Status, "dry_run", *dryRun,
				"rows", st.RunRows, "total_rows", st.Rows)
		}
		if failed {
			return 1
		}
	case "status":
		w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "JOB\tMODE\tSTATUS\tTHIS RUN\tTOTAL\tERROR")
		code := 0
		for _, r := range loadRows(ctx, jobs) {
			msg := r.State.LastError
			if r.Err != nil && !errors.Is(r.Err, core.ErrNotFound) {
				msg, code = r.Err.Error(), 1
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%s\n", r.Job, r.Mode, r.Status(), r.State.RunRows, r.State.Rows, msg)
		}
		w.Flush()
		return code
	case "tui":
		load := func(ctx context.Context) []tui.Row { return loadRows(ctx, jobs) }
		if err := tui.Run(ctx, load, max(*every, 100*time.Millisecond)); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return 0
}

func runJob(ctx context.Context, j config.Job, dryRun bool, log *slog.Logger) (core.State, error) {
	src, err := openSource(ctx, j, log.With("job", j.Name))
	if err != nil {
		return core.State{}, err
	}
	defer src.Close()

	r := &core.Runner{Source: src, Options: core.Options{
		Job:        j.Name,
		Mode:       core.Mode(j.Mode),
		ChunkSize:  j.ChunkSize,
		Workers:    j.Workers,
		Readers:    j.Readers,
		Sleep:      time.Duration(j.Sleep),
		MaxLag:     time.Duration(j.MaxLag),
		MaxRunTime: time.Duration(j.MaxRunTime),
		DryRun:     dryRun,
		Logger:     log,
	}}
	if j.Sink != nil {
		if r.Sink, err = openSink(*j.Sink); err != nil {
			return core.State{}, err
		}
	}
	switch j.Format {
	case "jsonl":
		r.Encoder = format.JSONL{}
	case "jsonl.gz":
		r.Encoder = format.JSONL{Gzip: true}
	default:
		r.Encoder = format.Parquet{}
	}
	return r.Run(ctx)
}

func openSource(ctx context.Context, j config.Job, log *slog.Logger) (core.Source, error) {
	c := j.Source
	dsn := os.Getenv(c.DSNEnv)
	if dsn == "" {
		return nil, fmt.Errorf("environment variable %s is not set", c.DSNEnv)
	}
	var replica string
	if c.ReplicaDSNEnv != "" {
		if replica = os.Getenv(c.ReplicaDSNEnv); replica == "" {
			return nil, fmt.Errorf("environment variable %s is not set", c.ReplicaDSNEnv)
		}
	}
	switch c.Driver {
	case "mysql":
		cfg := mysqlConfig(j, dsn, replica)
		cfg.Logger = log
		return mysql.Open(ctx, cfg)
	default:
		return nil, fmt.Errorf("unknown source driver %q", c.Driver)
	}
}

func mysqlConfig(j config.Job, dsn, replica string) mysql.Config {
	c := j.Source
	// Only a purge may read just the keys: an archive would lose the other
	// columns. Without order_by it makes purging slower: MySQL may then pick
	// another index over reading the table in order, and each delete has to fetch
	// its pages one by one.
	keysOnly := j.Mode == "purge" && c.OrderBy != ""
	return mysql.Config{
		DSN:        dsn,
		ReplicaDSN: replica,
		Table:      c.Table,
		Key:        c.Key,
		Where:      c.Where,
		OrderBy:    c.OrderBy,
		ScanWindow: c.ScanWindow,
		Deletes:    j.Mode != "copy",
		Purge:      j.Mode == "purge",
		KeysOnly:   keysOnly,
		// Several workers already load rows at the same time. Doing more would
		// put more load on the server than the setting asks for.
		LoadRows:      keysOnly && j.Workers == 1,
		MaxChunkBytes: j.MaxChunkMB << 20,

		IgnoreForeignKeys: c.ForeignKeys == "ignore",
	}
}

func openSink(c config.Sink) (core.Sink, error) {
	switch c.Driver {
	case "local":
		return local.New(c.Path)
	case "s3":
		return s3.New(s3.Config{Endpoint: c.Endpoint, Region: c.Region, Bucket: c.Bucket, Prefix: c.Prefix, Insecure: c.Insecure})
	default:
		return nil, fmt.Errorf("unknown sink driver %q", c.Driver)
	}
}

func loadRows(ctx context.Context, jobs []config.Job) []tui.Row {
	rows := make([]tui.Row, len(jobs))
	for i, j := range jobs {
		rows[i] = tui.Row{Job: j.Name, Mode: j.Mode}
		if j.Sink == nil {
			rows[i].Err = errors.New("this job has no sink, so its state is not recorded")
			continue
		}
		sink, err := openSink(*j.Sink)
		if err != nil {
			rows[i].Err = err
			continue
		}
		rows[i].State, rows[i].Err = core.LoadState(ctx, sink, j.Name)
	}
	return rows
}

// Command tp-archiver moves old database rows to cheaper storage.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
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

const usage = `tp-archiver moves old database rows to cheaper storage.

Usage:
  tp-archiver run      [-config FILE] [-dry-run] [JOB...]   run jobs once and exit
  tp-archiver validate [-config FILE]                       check the config file
  tp-archiver status   [-config FILE] [JOB...]              print the state of jobs
  tp-archiver reset    [-config FILE] [-yes] [-force] JOB... start a copy job again from the top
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
	var yes *bool
	var force *bool

	var dryRun *bool
	var every *time.Duration
	switch cmd {
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	case "version":
		fmt.Fprintln(stdout, version)
		return 0
	case "run":
		dryRun = fs.Bool("dry-run", false, "")
	case "tui":
		every = fs.Duration("every", 2*time.Second, "")
	case "reset":
		yes = fs.Bool("yes", false, "")
		force = fs.Bool("force", false, "")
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
	case "reset":
		if len(fs.Args()) == 0 {
			fmt.Fprintf(stderr, "reset needs a job name: resetting every copy job in the config by accident is too easy\n\n%s", usage)
			return 2
		}
		// One reader for the whole command: a scanner per job would read ahead and swallow the
		// answers meant for the jobs after it.
		answers := bufio.NewReader(stdin)
		code := 0
		for _, j := range jobs {
			if err := resetJob(ctx, j, *yes, *force, answers, stdout); err != nil {
				fmt.Fprintf(stderr, "%s: %v\n", j.Name, err)
				code = 1
			}
		}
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
	src, err := openSource(ctx, j)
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

func openSource(ctx context.Context, j config.Job) (core.Source, error) {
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
		return mysql.Open(ctx, mysqlConfig(j, dsn, replica))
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

// stdin is where reset reads its confirmation from; tests replace it.
var stdin io.Reader = os.Stdin

// resetJob puts a copy job back to the start of its table: the cursor is cleared and everything
// else is kept, so the next run reads the table again and writes chunks after the ones already
// archived. Deleting the state instead would start the chunk numbers at 0 and overwrite them.
func resetJob(ctx context.Context, j config.Job, yes, force bool, answers *bufio.Reader, stdout io.Writer) error {
	if j.Mode != "copy" {
		return fmt.Errorf("only a copy job resumes from a cursor: this one is in %s mode", j.Mode)
	}
	if j.Sink == nil {
		return errors.New("this job has no sink, so its state is not recorded")
	}
	sink, err := openSink(*j.Sink)
	if err != nil {
		return err
	}
	st, err := core.LoadState(ctx, sink, j.Name)
	if err != nil {
		return err
	}
	// A run that was killed, by SIGKILL or by an out-of-memory kill, never changes the status, so
	// the refusal alone would leave the job stuck; -force is the way out, and -yes is not (#42).
	if st.Status == core.StatusRunning {
		if !force {
			return errors.New("a run of this job is in progress: stop it before resetting the cursor. " +
				"A run that was killed, by SIGKILL or by the machine running out of memory, leaves this status behind: " +
				"use -force to reset it anyway, or run the job once more until it completes")
		}
		fmt.Fprintf(stdout, "%s: its last run left the status running, so it may have been killed; resetting it anyway\n", j.Name)
	}
	if st.Cursor == nil {
		fmt.Fprintf(stdout, "%s: the cursor is already empty, so the next run starts at the beginning of the table\n", j.Name)
		return nil
	}
	if !yes {
		fmt.Fprintf(stdout, "%s: the next run will read the table from the start and write chunk %d onwards, keeping the %d row(s) archived so far. Reset it? [y/N] ", j.Name, st.NextSeq, st.Rows)
		answer, err := confirmed(ctx, answers)
		if err != nil {
			return err
		}
		if !answer {
			fmt.Fprintf(stdout, "%s: left as it is\n", j.Name)
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The answer may have taken a while: a run that finished in between has saved a newer state,
	// and writing the one loaded before the question would lower next_seq and overwrite chunks.
	latest, err := core.LoadState(ctx, sink, j.Name)
	if err != nil {
		return err
	}
	if latest.NextSeq != st.NextSeq || !latest.UpdatedAt.Equal(st.UpdatedAt) {
		return errors.New("the job changed while the question was open: nothing was reset, run the command again")
	}
	// SaveState writes to the path of the job named inside the file, which is not the directory
	// that was read if the job's storage was copied or renamed.
	latest.Job = j.Name
	latest.Cursor = nil
	if err := core.SaveState(ctx, sink, latest); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "%s: cursor cleared; the next run reads the table from the start and writes chunk %d onwards\n", j.Name, latest.NextSeq)
	return nil
}

// confirmed reads one answer and takes only y or yes as a yes. It gives up when ctx is done, so
// Ctrl-C at the question does not leave the command waiting for an answer.
func confirmed(ctx context.Context, answers *bufio.Reader) (bool, error) {
	type reply struct {
		line string
		err  error
	}
	replies := make(chan reply, 1)
	go func() {
		line, err := answers.ReadString('\n')
		replies <- reply{line: line, err: err}
	}()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case got := <-replies:
		if got.err != nil && got.line == "" {
			return false, nil
		}
		switch strings.ToLower(strings.TrimSpace(got.line)) {
		case "y", "yes":
			return true, nil
		}
		return false, nil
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

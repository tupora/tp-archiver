package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/tupora/tp-archiver/internal/config"
	"github.com/tupora/tp-archiver/internal/core"
	"github.com/tupora/tp-archiver/internal/format"
	"github.com/tupora/tp-archiver/internal/source/mysql"
)

// chunkFlags adds the options that select chunks.
func chunkFlags(fs *flag.FlagSet, r *core.Range) {
	fs.IntVar(&r.From, "from", r.From, "")
	fs.IntVar(&r.To, "to", r.To, "")
}

// errPurge explains why a purge job has no archive. A job that used to archive
// may still have one.
var errPurge = errors.New("the mode of this job is purge, which deletes rows without keeping a copy; " +
	"if the job has archived rows before, set its mode back to archive or copy to use this command")

// verifyJobs checks the archives of the jobs and reports whether all are good.
// Purge jobs have none. That is only an error if someone asked for the job by
// name, so that all other jobs can be checked with one command.
func verifyJobs(ctx context.Context, jobs []config.Job, r core.Range, named bool, log *slog.Logger) bool {
	good := true
	for _, j := range jobs {
		if j.Mode == string(core.ModePurge) {
			if named {
				log.Error("verify failed", "job", j.Name, "error", errPurge)
				good = false
			} else {
				log.Info("nothing to verify", "job", j.Name, "reason", errPurge.Error())
			}
			continue
		}
		res, err := verifyJob(ctx, j, r, log)
		log := log.With("job", j.Name, "chunks_intact", res.Chunks, "rows", res.Rows, "bytes", res.Bytes,
			"unfinished_chunks", res.Unfinished, "problems", res.Problems)
		switch {
		case err != nil:
			log.Error("verify failed", "error", err)
			good = false
		case res.Problems > 0:
			log.Error("verify found problems")
			good = false
		default:
			log.Info("verify finished")
		}
	}
	return good
}

func verifyJob(ctx context.Context, j config.Job, r core.Range, log *slog.Logger) (core.VerifyResult, error) {
	sink, err := openSink(*j.Sink)
	if err != nil {
		return core.VerifyResult{}, err
	}
	return core.Verify(ctx, sink, j.Name, r, log)
}

type restoreFlags struct {
	table               string
	chunks              core.Range
	dryRun, skipMissing bool
}

// restoreJob restores the archive of a job and reports whether that succeeded.
func restoreJob(ctx context.Context, j config.Job, f restoreFlags, log *slog.Logger) bool {
	table := cmp.Or(f.table, j.Source.Table)
	log = log.With("table", table, "dry_run", f.dryRun)
	if table == j.Source.Table && j.Mode == string(core.ModeArchive) && !f.dryRun {
		log.Warn("restoring into the table that the job archives: its next run archives and deletes the rows again if they match its where condition", "job", j.Name)
	}
	res, err := runRestore(ctx, j, table, f, log)
	log = log.With("job", j.Name, "chunks", res.Chunks, "rows", res.Rows, "inserted", res.Inserted, "existing", res.Existing, "missing_chunks", res.Missing)
	if err != nil {
		log.Error("restore failed; rows inserted so far stay in the table, and running it again goes on after them", "error", err)
		return false
	}
	log.Info("restore finished")
	return true
}

func runRestore(ctx context.Context, j config.Job, table string, f restoreFlags, log *slog.Logger) (core.RestoreResult, error) {
	var none core.RestoreResult
	if j.Mode == string(core.ModePurge) {
		return none, errPurge
	}
	sink, err := openSink(*j.Sink)
	if err != nil {
		return none, err
	}
	target, err := openTarget(ctx, j, table, log)
	if err != nil {
		return none, err
	}
	defer target.Close()
	r := &core.Restorer{
		Sink:   sink,
		Target: target,
		// The format of the job may have changed since a chunk was written.
		Decoders: []core.Decoder{format.Parquet{}, format.JSONL{}, format.JSONL{Gzip: true}},
		Options: core.RestoreOptions{Job: j.Name, Range: f.chunks, DryRun: f.dryRun,
			SkipMissing: f.skipMissing, Logger: log},
	}
	if f.table == "" {
		r.Options.Table = table
	}
	return r.Run(ctx)
}

func openTarget(ctx context.Context, j config.Job, table string, log *slog.Logger) (core.Target, error) {
	c := j.Source
	dsn := os.Getenv(c.DSNEnv)
	if dsn == "" {
		return nil, fmt.Errorf("environment variable %s is not set", c.DSNEnv)
	}
	switch c.Driver {
	case "mysql":
		return mysql.OpenTarget(ctx, mysql.TargetConfig{DSN: dsn, Table: table, Key: c.Key, Logger: log})
	default:
		return nil, fmt.Errorf("unknown source driver %q", c.Driver)
	}
}

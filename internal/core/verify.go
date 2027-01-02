package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
)

// VerifyResult is what Verify found.
type VerifyResult struct {
	Chunks int   // chunks that are as the job wrote them
	Rows   int64 // rows in those chunks
	Bytes  int64
	// Unfinished is how many sequence numbers were left out, because no rows
	// were deleted after writing them.
	Unfinished int
	// Problems is how many chunks are missing, damaged or could not be read. A
	// state.json that lacks chunks is one more.
	Problems int
}

// maxReadErrors is after how many chunks in a row that could not be read Verify
// gives up. By then the storage is probably not reachable at all.
const maxReadErrors = 3

// Verify compares the files of an archive with their manifests. It logs every
// problem and goes on with the next chunk. The archive is only good if the
// error is nil and there are no problems.
func Verify(ctx context.Context, sink Sink, job string, r Range, log *slog.Logger) (VerifyResult, error) {
	var res VerifyResult
	a, err := openArchive(ctx, sink, job)
	if err != nil {
		return res, err
	}
	first, last, err := a.limits(r)
	if err != nil {
		return res, err
	}
	if a.st.Status == StatusRunning {
		log.Warn("the job is running, or its last run died; chunks that it writes from now on are not checked", "job", job)
	}
	readErrors, listed, unexplained := 0, int64(0), 0
	for seq := first; seq <= last; seq++ {
		if a.unfinished[seq] {
			res.Unfinished++
			continue
		}
		m, err := a.manifest(ctx, seq)
		if err == nil {
			listed += int64(m.Rows)
			err = a.object(ctx, m, io.Discard)
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		if err == nil {
			res.Chunks++
			res.Rows += int64(m.Rows)
			res.Bytes += int64(m.Bytes)
			readErrors = 0
			continue
		}
		res.Problems++
		var d *damage
		if errors.As(err, &d) {
			log.Error("chunk is not intact", "job", job, "seq", seq, "error", err)
			readErrors = 0
			if d.noManifest && !a.recorded(seq) {
				unexplained++
			}
			continue
		}
		log.Error("chunk could not be checked", "job", job, "seq", seq, "error", err)
		if readErrors++; readErrors == maxReadErrors && seq < last {
			return res, fmt.Errorf("gave up after %d read errors in a row; chunks %d to %d were not checked: %w", readErrors, seq+1, last, err)
		}
	}
	if unexplained > 0 && unexplained == res.Problems && last-first == a.st.NextSeq-1 {
		a.explain(listed, unexplained, log)
	}
	if r.To != -1 {
		return res, nil
	}
	found, err := a.later(ctx)
	var d *damage
	switch {
	case errors.As(err, &d):
		log.Error("the archive has more chunks than the state", "job", job, "error", err)
		res.Problems++
	case err != nil:
		return res, err
	case len(found) > 0:
		a.warnLater(len(found), log.With("job", job))
	}
	return res, nil
}

// explain compares the manifests with the number of rows that the job counted,
// to tell what missing manifests may mean if older versions did not record it.
// It is a hint and no proof. A purge counts rows without writing manifests. A
// run that dies between the two writes a manifest without counting its rows,
// which can hide that another one was lost.
func (a *archive) explain(listed int64, missing int, log *slog.Logger) {
	if listed < a.st.Rows {
		log.Error("the manifests list fewer rows than the job counted, so rows are probably missing, unless this job has also run in purge mode",
			"job", a.st.Job, "missing_manifests", missing, "rows_in_manifests", listed, "rows_counted", a.st.Rows)
		return
	}
	log.Warn("the manifests list all rows that the job counted, so the missing ones are probably of failed runs, and no rows are lost; this cannot be proven",
		"job", a.st.Job, "missing_manifests", missing, "rows_in_manifests", listed, "rows_counted", a.st.Rows)
}

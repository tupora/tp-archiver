package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// Job statuses recorded in State.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	// StatusPartial means the run stopped cleanly at its time limit.
	StatusPartial = "partial"
	StatusFailed  = "failed"
)

// State is the checkpoint of a job. It is stored in the job's sink so that
// any later run, on any machine, can resume and the dashboard can read it.
type State struct {
	Job    string `json:"job"`
	Status string `json:"status"`
	// Cursor is where the source had read up to. Only copy mode resumes from
	// it. Runs with several readers leave it empty.
	Cursor any `json:"cursor"`
	// NextSeq is the sequence number of the next chunk to write.
	NextSeq int `json:"next_seq"`
	// Unfinished lists the sequence numbers below NextSeq that have been given
	// to a chunk but have no checkpoint. After a failed run they stay here for
	// good. Rows are only deleted after the checkpoint, so nothing is lost if
	// the files with these numbers are missing or incomplete.
	Unfinished []int `json:"unfinished,omitempty"`
	// UnfinishedFrom is the sequence number from which on Unfinished lists all
	// of them. It is nil in a state that an older version wrote.
	UnfinishedFrom *int `json:"unfinished_from,omitempty"`
	// CreatedAt is when the job ran for the first time. No chunk can be older. It
	// is nil if that was with an older version.
	CreatedAt *time.Time `json:"created_at,omitempty"`
	// Rows and Deleted are totals across all runs; RunRows covers the latest run.
	Rows      int64     `json:"rows"`
	Deleted   int64     `json:"deleted"`
	RunRows   int64     `json:"run_rows"`
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
	LastError string    `json:"last_error,omitempty"`
}

// Manifest describes one archived chunk and is stored next to it.
type Manifest struct {
	Job    string `json:"job"`
	Seq    int    `json:"seq"`
	Object string `json:"object"`
	// Table is the one that the rows were read from. It is empty in manifests
	// that older versions wrote.
	Table     string    `json:"table,omitempty"`
	Rows      int       `json:"rows"`
	Bytes     int       `json:"bytes"`
	SHA256    string    `json:"sha256"`
	FirstKey  any       `json:"first_key"` // in read order
	LastKey   any       `json:"last_key"`
	CreatedAt time.Time `json:"created_at"`
	// Columns has the kinds and types of the columns, which JSON lines do not
	// show. It is empty in manifests that older versions wrote.
	Columns []Column `json:"columns,omitempty"`
}

func statePath(job string) string { return job + "/state.json" }

// chunkPath is the name of a chunk's files without their extension.
func chunkPath(job string, seq int) string { return fmt.Sprintf("%s/chunk-%08d", job, seq) }

func manifestPath(job string, seq int) string { return chunkPath(job, seq) + ".manifest.json" }

// LoadState reads a job's state from the sink. It returns ErrNotFound if the
// job has never run.
func LoadState(ctx context.Context, sink Sink, job string) (State, error) {
	var st State
	var data bytes.Buffer
	if err := sink.Get(ctx, statePath(job), &data); err != nil {
		return st, err
	}
	dec := json.NewDecoder(&data)
	dec.UseNumber()
	if err := dec.Decode(&st); err != nil {
		return st, fmt.Errorf("decode state for job %q: %w", job, err)
	}
	st.Cursor = restoreKey(st.Cursor)
	return st, nil
}

// SaveState writes a job's state to the sink.
func SaveState(ctx context.Context, sink Sink, st State) error {
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return sink.Put(ctx, statePath(st.Job), data)
}

// restoreKey turns the JSON numbers in a cursor back into integers without
// losing precision.
func restoreKey(k any) any {
	if parts, ok := k.([]any); ok {
		for i := range parts {
			parts[i] = restoreKey(parts[i])
		}
		return parts
	}
	n, ok := k.(json.Number)
	if !ok {
		return k
	}
	if i, err := n.Int64(); err == nil {
		return i
	}
	if u, err := strconv.ParseUint(n.String(), 10, 64); err == nil {
		return u
	}
	return n.String()
}

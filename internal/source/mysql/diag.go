package mysql

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tupora/tp-archiver/internal/core"
)

// Diagnostic code. It must not reach a release.

// Diag reports whether TP_DIAG, a list separated by commas, has the flag.
func Diag(flag string) bool {
	return strings.Contains(","+os.Getenv("TP_DIAG")+",", ","+flag+",")
}

var (
	diagRead, diagDelete, diagLoad atomic.Int64 // nanoseconds
	diagExplain                    sync.Once
)

func (s *Source) ReadChunk(ctx context.Context, cursor any, limit int) (*core.Chunk, error) {
	start := time.Now()
	defer func() { diagRead.Add(int64(time.Since(start))) }()
	return s.readChunk(ctx, cursor, limit)
}

func (s *Source) DeleteChunk(ctx context.Context, c *core.Chunk) (int64, error) {
	rows := 0
	switch {
	case Diag("half"):
		rows = len(c.Keys) / 2
	case Diag("all"):
		rows = len(c.Keys)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if rows > 0 {
			s.loadBack(ctx, c.Keys, rows)
		}
	}()
	start := time.Now()
	n, err := s.deleteChunk(ctx, c)
	diagDelete.Add(int64(time.Since(start)))
	<-done
	return n, err
}

// loadBack reads the last rows of a chunk in key order, starting at the end.
func (s *Source) loadBack(ctx context.Context, keys []any, rows int) {
	key := quote(s.cfg.Key)
	q := "SELECT COUNT(*) FROM (SELECT " + key + " FROM " + quote(s.cfg.Table) + " WHERE " + key +
		" IN (?" + strings.Repeat(",?", len(keys)-1) + ") ORDER BY " + key + " DESC LIMIT ?) AS r"
	args := append(append([]any{}, keys...), rows)
	diagExplain.Do(func() {
		plan, err := s.query(ctx, "EXPLAIN FORMAT=TREE "+q, args)
		if err != nil {
			fmt.Fprintln(os.Stderr, "DIAG explain:", err)
			return
		}
		text := fmt.Sprint(plan.Rows)
		fmt.Fprintln(os.Stderr, "DIAG plan:", strings.ReplaceAll(text[:min(len(text), 400)], "\n", " "))
	})
	start := time.Now()
	var n int
	if err := s.db.QueryRowContext(ctx, q, args...).Scan(&n); err != nil {
		fmt.Fprintln(os.Stderr, "DIAG load:", err)
	}
	diagLoad.Add(int64(time.Since(start)))
}

func diagReport() {
	fmt.Fprintf(os.Stderr, "DIAG times: read %.2f s, delete %.2f s, load %.2f s\n",
		float64(diagRead.Load())/1e9, float64(diagDelete.Load())/1e9, float64(diagLoad.Load())/1e9)
}

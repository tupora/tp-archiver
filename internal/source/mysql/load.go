package mysql

import (
	"context"
	"math"
	"strings"
	"sync"
	"time"
)

// farApart is the average distance between the keys of a chunk from which on
// its rows count as spread out. Rows that are closer share pages, and loading
// those ahead of the delete costs more than it saves.
const farApart = 100

// minLoadPool is the smallest buffer pool, in bytes, with which rows are loaded
// ahead. With 128 MB there was no clear gain, and reading during a delete can
// make the server load many pages twice.
const minLoadPool = 256 << 20

// loadWait is how long loading may go on after the delete of a chunk is done.
const loadWait = time.Second

// canLoadRows reports whether the server has enough memory to load rows ahead.
// If it does not say, the answer is no.
func (s *Source) canLoadRows(ctx context.Context) bool {
	var pool int64
	err := s.db.QueryRowContext(ctx, "SELECT @@innodb_buffer_pool_size").Scan(&pool)
	return err == nil && pool >= minLoadPool
}

// spreadOut reports whether the rows with these keys are probably in different
// pages. It can only tell for integers, and says no for other keys.
func spreadOut(keys []any) bool {
	if len(keys) < 2 {
		return false
	}
	low, high := uint64(math.MaxUint64), uint64(0)
	for _, key := range keys {
		n, isInt := toUint(key)
		if !isInt {
			return false
		}
		if _, signed := key.(int64); signed {
			n += 1 << 63 // puts negative keys before the others
		}
		low, high = min(low, n), max(high, n)
	}
	return (high-low)/uint64(len(keys)) >= farApart
}

// loadQuery builds a read of the half of a chunk's rows with the highest keys,
// from the highest down. It returns only their number.
func (s *Source) loadQuery(keys []any) (string, []any) {
	key := quote(s.cfg.Key)
	return "SELECT COUNT(*) FROM (SELECT " + key + " FROM " + quote(s.cfg.Table) + " WHERE " + key +
			" IN (?" + strings.Repeat(",?", len(keys)-1) + ") ORDER BY " + key + " DESC LIMIT ?) AS loaded",
		append(append([]any{}, keys...), len(keys)/2)
}

// startLoading runs loadRows in the background. The delete calls the returned
// function when it is done. Loading has usually ended by then. If not, it gets
// loadWait to do so, because cancelling it closes its connection. It must not
// take longer, or a load that hangs keeps a finished delete from being recorded.
func (s *Source) startLoading(ctx context.Context, keys []any) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var load sync.WaitGroup
	load.Go(func() { s.loadRows(ctx, keys) })
	return func() {
		timer := time.AfterFunc(loadWait, cancel)
		load.Wait()
		timer.Stop()
		cancel()
	}
}

// loadRows brings rows into the server's memory while DeleteChunk deletes them.
// The delete goes through the keys from the lowest up, so the two meet in the
// middle. It takes no locks. It has no effect on what is deleted, so an error
// is not reported: whatever is wrong with the server, the delete will notice.
//
// If the key is not the primary key, the server may answer from the key's index
// alone. Then this does not help.
func (s *Source) loadRows(ctx context.Context, keys []any) {
	q, args := s.loadQuery(keys)
	var n int
	_ = s.db.QueryRowContext(ctx, q, args...).Scan(&n)
}

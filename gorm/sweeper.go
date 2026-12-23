package ekgorm

import (
	"context"
	"log"
	"time"

	"gorm.io/gorm"
)

// Sweeper deletes expired rows from a Log's table on a timer. Run one per
// replica. Two sweepers deleting the same rows is harmless: the second
// DELETE finds nothing.
type Sweeper struct {
	db       *gorm.DB
	table    string
	interval time.Duration
	logf     func(format string, args ...any)
}

// SweeperOptions configures a Sweeper.
type SweeperOptions struct {
	// Table names the Log's table. The default is DefaultTable.
	Table string
	// Interval sets the time between sweeps. The default is one minute.
	Interval time.Duration
	// Logger reports sweeps that delete rows, and failed sweeps. The
	// default is log.Printf.
	Logger func(format string, args ...any)
}

// NewSweeper returns a Sweeper on db.
func NewSweeper(db *gorm.DB, opts SweeperOptions) *Sweeper {
	if opts.Table == "" {
		opts.Table = DefaultTable
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Minute
	}
	if opts.Logger == nil {
		opts.Logger = log.Printf
	}
	return &Sweeper{db: db, table: opts.Table, interval: opts.Interval, logf: opts.Logger}
}

// Run sweeps once at start, then every Interval, until ctx ends. A failed
// sweep is logged and the loop goes on. Run returns nil.
func (s *Sweeper) Run(ctx context.Context) error {
	tick := time.NewTicker(s.interval)
	defer tick.Stop()
	for {
		if n, err := s.SweepOnce(ctx); err != nil {
			s.logf("[ekgorm.sweeper] sweep of %s failed: %v", s.table, err)
		} else if n > 0 {
			s.logf("[ekgorm.sweeper] removed %d expired rows from %s", n, s.table)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// SweepOnce deletes rows whose expiry has passed and returns how many.
func (s *Sweeper) SweepOnce(ctx context.Context) (int64, error) {
	res := s.db.WithContext(ctx).Table(s.table).Where("expires_at < ?", time.Now()).Delete(&row{})
	return res.RowsAffected, res.Error
}

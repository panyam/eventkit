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
	// Table is the Log's table. The default is DefaultTable.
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
// It works one stream at a time. For each, it locks the stream's row,
// deletes the expired entries and raises the stream's floor to the
// highest cursor it removed. A reader from an older cursor then sees
// Truncated.
func (s *Sweeper) SweepOnce(ctx context.Context) (int64, error) {
	now := time.Now()
	db := s.db.WithContext(ctx)
	var streams []string
	if err := db.Table(s.table).Distinct("stream").Where("expires_at < ?", now).Pluck("stream", &streams).Error; err != nil {
		return 0, err
	}
	var total int64
	for _, stream := range streams {
		err := db.Transaction(func(tx *gorm.DB) error {
			st, err := lockStream(tx, streamsTable(s.table), stream)
			if err != nil {
				return err
			}
			expired := func() *gorm.DB {
				return tx.Table(s.table).Where("stream = ? AND expires_at < ?", stream, now)
			}
			var last []row
			if err := expired().Select("cursor").Order("cursor DESC").Limit(1).Find(&last).Error; err != nil {
				return err
			}
			if len(last) == 0 {
				return nil
			}
			res := expired().Delete(&row{})
			if res.Error != nil {
				return res.Error
			}
			total += res.RowsAffected
			return raiseFloor(tx, streamsTable(s.table), st, last[0].Cursor)
		})
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

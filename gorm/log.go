// Package ekgorm puts eventkit's Log in a SQL table through GORM. It's
// tested on Postgres and SQLite. Every process pointed at the same
// database shares the streams.
package ekgorm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/panyam/eventkit"
)

// DefaultTable is the table a Log uses when LogOptions.Table is empty.
const DefaultTable = "eventkit_log"

// row is one entry. ID is the insertion order, and it also supplies
// minted cursors. Cursor is the caller's cursor, or a copy of ID.
type row struct {
	ID        int64      `gorm:"primaryKey;autoIncrement"`
	Stream    string     `gorm:"not null;index:,composite:stream_cursor"`
	Cursor    int64      `gorm:"not null;index:,composite:stream_cursor"`
	Payload   []byte     `gorm:"not null"`
	ExpiresAt *time.Time `gorm:"index"`
}

// Log is an eventkit.Log in one table. Rows of every stream share it,
// keyed by stream and cursor.
//
// A caller's cursors may arrive in any order; Read filters by cursor
// value and returns rows in insertion order. A minted cursor is the
// row's autoincrement ID, so minted cursors increase across all streams.
//
// The Log doesn't cap streams by count. Each row expires after
// LogOptions.TTL, and a Sweeper deletes expired rows. Read reports
// Truncated when After is below the oldest cursor the stream keeps.
//
// Wait polls Latest every LogOptions.PollInterval.
type Log[T any] struct {
	db    *gorm.DB
	table string
	codec eventkit.Codec[T]
	ttl   time.Duration
	poll  time.Duration
}

// LogOptions configures a Log.
type LogOptions[T any] struct {
	// Table is the table name. The default is DefaultTable.
	Table string
	// TTL sets each row's expiry. 0 keeps rows until Truncate.
	TTL time.Duration
	// Codec encodes values. The default is eventkit.JSONCodec.
	Codec eventkit.Codec[T]
	// PollInterval sets how often Wait checks for a new entry. The
	// default is 200ms.
	PollInterval time.Duration
	// SkipAutoMigrate leaves the schema to an outside migration tool.
	SkipAutoMigrate bool
}

// NewLog returns a Log on db, creating its table unless SkipAutoMigrate
// is set. The caller closes db.
func NewLog[T any](db *gorm.DB, opts LogOptions[T]) (*Log[T], error) {
	if db == nil {
		return nil, errors.New("ekgorm.NewLog: db is required")
	}
	if opts.Table == "" {
		opts.Table = DefaultTable
	}
	if opts.Codec == nil {
		opts.Codec = eventkit.JSONCodec[T]{}
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 200 * time.Millisecond
	}
	if !opts.SkipAutoMigrate {
		if err := db.Table(opts.Table).AutoMigrate(&row{}); err != nil {
			return nil, fmt.Errorf("ekgorm: migrate %s: %w", opts.Table, err)
		}
	}
	return &Log[T]{db: db, table: opts.Table, codec: opts.Codec, ttl: opts.TTL, poll: opts.PollInterval}, nil
}

func (l *Log[T]) q(ctx context.Context) *gorm.DB {
	return l.db.WithContext(ctx).Table(l.table)
}

// Append implements eventkit.Log. A minted cursor costs one more UPDATE
// in the same transaction, because the ID is known only after the INSERT.
func (l *Log[T]) Append(ctx context.Context, req eventkit.AppendRequest[T]) (eventkit.AppendResponse, error) {
	c, err := eventkit.ParseCursor(req.Cursor)
	if err != nil {
		return eventkit.AppendResponse{}, err
	}
	body, err := l.codec.Encode(req.Value)
	if err != nil {
		return eventkit.AppendResponse{}, fmt.Errorf("ekgorm: encode: %w", err)
	}
	r := row{Stream: req.Stream, Cursor: c, Payload: body}
	if l.ttl > 0 {
		exp := time.Now().Add(l.ttl)
		r.ExpiresAt = &exp
	}
	if req.Cursor != "" {
		if err := l.q(ctx).Create(&r).Error; err != nil {
			return eventkit.AppendResponse{}, err
		}
		return eventkit.AppendResponse{Cursor: req.Cursor}, nil
	}
	err = l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Table(l.table).Create(&r).Error; err != nil {
			return err
		}
		return tx.Table(l.table).Where("id = ?", r.ID).Update("cursor", r.ID).Error
	})
	if err != nil {
		return eventkit.AppendResponse{}, err
	}
	return eventkit.AppendResponse{Cursor: eventkit.FormatCursor(r.ID)}, nil
}

// Read implements eventkit.Log.
func (l *Log[T]) Read(ctx context.Context, req eventkit.ReadRequest) (eventkit.ReadResponse[T], error) {
	after, err := eventkit.ParseCursor(req.After)
	if err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 1
	}
	q := l.q(ctx).Where("stream = ?", req.Stream)
	if req.After != "" {
		q = q.Where("cursor > ?", after)
	}
	var rows []row
	if err := q.Order("id ASC").Limit(limit).Find(&rows).Error; err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	out := eventkit.ReadResponse[T]{Next: req.After}
	if out.Entries, err = l.decode(rows); err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	if n := len(out.Entries); n > 0 {
		out.Next = out.Entries[n-1].Cursor
	} else {
		latest, err := l.Latest(ctx, eventkit.LatestRequest{Stream: req.Stream})
		if err != nil {
			return eventkit.ReadResponse[T]{}, err
		}
		if latest.Cursor != "" {
			out.Next = latest.Cursor
		}
	}
	if after > 0 {
		var oldest struct{ V *int64 }
		if err := l.q(ctx).Where("stream = ?", req.Stream).Select("MIN(cursor) AS v").Scan(&oldest).Error; err != nil {
			return eventkit.ReadResponse[T]{}, err
		}
		out.Truncated = oldest.V != nil && after < *oldest.V
	}
	return out, nil
}

// Tail implements eventkit.Log.
func (l *Log[T]) Tail(ctx context.Context, req eventkit.TailRequest) (eventkit.TailResponse[T], error) {
	if req.N <= 0 {
		return eventkit.TailResponse[T]{}, nil
	}
	var rows []row
	if err := l.q(ctx).Where("stream = ?", req.Stream).Order("id DESC").Limit(req.N).Find(&rows).Error; err != nil {
		return eventkit.TailResponse[T]{}, err
	}
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
	entries, err := l.decode(rows)
	return eventkit.TailResponse[T]{Entries: entries}, err
}

// Latest implements eventkit.Log. It returns the cursor of the row
// inserted last.
func (l *Log[T]) Latest(ctx context.Context, req eventkit.LatestRequest) (eventkit.LatestResponse, error) {
	var rows []row
	if err := l.q(ctx).Select("cursor").Where("stream = ?", req.Stream).Order("id DESC").Limit(1).Find(&rows).Error; err != nil {
		return eventkit.LatestResponse{}, err
	}
	if len(rows) == 0 {
		return eventkit.LatestResponse{}, nil
	}
	return eventkit.LatestResponse{Cursor: eventkit.FormatCursor(rows[0].Cursor)}, nil
}

// Truncate implements eventkit.Log.
func (l *Log[T]) Truncate(ctx context.Context, req eventkit.TruncateRequest) (eventkit.TruncateResponse, error) {
	through, err := eventkit.ParseCursor(req.Through)
	if err != nil {
		return eventkit.TruncateResponse{}, err
	}
	q := l.q(ctx).Where("stream = ?", req.Stream)
	if req.Through != "" {
		q = q.Where("cursor <= ?", through)
	}
	res := q.Delete(&row{})
	if res.Error != nil {
		return eventkit.TruncateResponse{}, res.Error
	}
	return eventkit.TruncateResponse{Removed: int(res.RowsAffected)}, nil
}

// Wait implements eventkit.Log.
func (l *Log[T]) Wait(ctx context.Context, req eventkit.WaitRequest) (eventkit.WaitResponse, error) {
	after, err := eventkit.ParseCursor(req.After)
	if err != nil {
		return eventkit.WaitResponse{}, err
	}
	tick := time.NewTicker(l.poll)
	defer tick.Stop()
	for {
		latest, err := l.Latest(ctx, eventkit.LatestRequest{Stream: req.Stream})
		if err != nil {
			if ctx.Err() != nil {
				return eventkit.WaitResponse{}, ctx.Err()
			}
			return eventkit.WaitResponse{}, err
		}
		if latest.Cursor != "" {
			if n, _ := eventkit.ParseCursor(latest.Cursor); req.After == "" || n > after {
				return eventkit.WaitResponse{Latest: latest.Cursor}, nil
			}
		}
		select {
		case <-ctx.Done():
			return eventkit.WaitResponse{}, ctx.Err()
		case <-tick.C:
		}
	}
}

// ProvidesCursor implements eventkit.CursorProvidingStore. The Log mints
// for every stream.
func (l *Log[T]) ProvidesCursor(string) bool { return true }

func (l *Log[T]) decode(rows []row) ([]eventkit.Entry[T], error) {
	if len(rows) == 0 {
		return nil, nil
	}
	out := make([]eventkit.Entry[T], 0, len(rows))
	for _, r := range rows {
		v, err := l.codec.Decode(r.Payload)
		if err != nil {
			return nil, fmt.Errorf("ekgorm: decode row %d: %w", r.ID, err)
		}
		out = append(out, eventkit.Entry[T]{Cursor: eventkit.FormatCursor(r.Cursor), Value: v})
	}
	return out, nil
}

var (
	_ eventkit.Log[int]             = (*Log[int])(nil)
	_ eventkit.CursorProvidingStore = (*Log[int])(nil)
)

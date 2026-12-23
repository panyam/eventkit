// Package ekgorm puts eventkit's Log in SQL tables through GORM. It's
// tested on Postgres and SQLite. Every process pointed at the same
// database shares the streams.
package ekgorm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/panyam/eventkit"
)

// DefaultTable is the table a Log uses when LogOptions.Table is empty.
const DefaultTable = "eventkit_log"

// row is one entry. Seq is the insertion order, so it orders equal
// cursors. Cursor and EntryID are bytes, which Postgres and SQLite both
// compare byte by byte with no collation.
type row struct {
	Seq       int64      `gorm:"primaryKey;autoIncrement"`
	Stream    string     `gorm:"not null;uniqueIndex:,composite:stream_entry;index:,composite:stream_cursor"`
	EntryID   []byte     `gorm:"column:entry_id;not null;uniqueIndex:,composite:stream_entry"`
	Cursor    []byte     `gorm:"not null;index:,composite:stream_cursor"`
	Payload   []byte     `gorm:"not null"`
	ExpiresAt *time.Time `gorm:"index"`
}

// streamRow holds one stream's counters in the "<table>_streams" table.
// Top is the highest cursor the stream has held, and Floor the highest
// removed. Either is nil until it has a value.
type streamRow struct {
	Stream  string `gorm:"primaryKey"`
	Version int64  `gorm:"not null;default:0"`
	Mint    int64  `gorm:"not null;default:0"`
	Top     []byte
	Floor   []byte
}

// Log is an eventkit.Log in two tables. Entries of every stream share
// the entries table. The "<table>_streams" table has one row per stream
// with its Version, mint counter, top and floor.
//
// Append runs in one transaction. Its first statement updates the
// stream's row, which locks it on Postgres, so Appends to one stream
// take turns. SQLite serializes all writers anyway.
//
// The Log doesn't cap streams by count. Each row expires after
// LogOptions.TTL, and a Sweeper deletes expired rows and raises each
// stream's floor.
//
// Wait polls the stream's Version every LogOptions.PollInterval.
type Log[T any] struct {
	db      *gorm.DB
	table   string
	streams string
	codec   eventkit.Codec[T]
	ttl     time.Duration
	poll    time.Duration
	rules   eventkit.Rules
}

// LogOptions configures a Log.
type LogOptions[T any] struct {
	// Table is the entries table. The streams table is Table +
	// "_streams". The default is DefaultTable.
	Table string
	// Rules are the cursor checks Append runs.
	Rules eventkit.Rules
	// TTL sets each row's expiry. 0 keeps rows until Truncate.
	TTL time.Duration
	// Codec encodes values. The default is eventkit.JSONCodec.
	Codec eventkit.Codec[T]
	// PollInterval sets how often Wait checks the Version. The default
	// is 200ms.
	PollInterval time.Duration
	// SkipAutoMigrate leaves the schema to an outside migration tool.
	SkipAutoMigrate bool
}

// NewLog returns a Log on db, creating its tables unless SkipAutoMigrate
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
	l := &Log[T]{db: db, table: opts.Table, streams: streamsTable(opts.Table), codec: opts.Codec,
		ttl: opts.TTL, poll: opts.PollInterval, rules: opts.Rules}
	if !opts.SkipAutoMigrate {
		if err := db.Table(l.table).AutoMigrate(&row{}); err != nil {
			return nil, fmt.Errorf("ekgorm: migrate %s: %w", l.table, err)
		}
		if err := db.Table(l.streams).AutoMigrate(&streamRow{}); err != nil {
			return nil, fmt.Errorf("ekgorm: migrate %s: %w", l.streams, err)
		}
	}
	return l, nil
}

func streamsTable(table string) string { return table + "_streams" }

// Rules implements eventkit.Log.
func (l *Log[T]) Rules() eventkit.Rules { return l.rules }

func (l *Log[T]) entries(tx *gorm.DB, stream string) *gorm.DB {
	return tx.Table(l.table).Where("stream = ?", stream)
}

// lockStream creates the stream's row if it's missing, locks it, and
// returns it.
func lockStream(tx *gorm.DB, table, stream string) (streamRow, error) {
	if err := tx.Table(table).Clauses(clause.OnConflict{DoNothing: true}).Create(&streamRow{Stream: stream}).Error; err != nil {
		return streamRow{}, err
	}
	if err := tx.Table(table).Where("stream = ?", stream).Update("version", gorm.Expr("version")).Error; err != nil {
		return streamRow{}, err
	}
	var st streamRow
	err := tx.Table(table).Where("stream = ?", stream).Take(&st).Error
	return st, err
}

// raiseFloor sets the stream's floor to c when c is above it. The caller
// holds the stream's lock and passes its row.
func raiseFloor(tx *gorm.DB, table string, st streamRow, c []byte) error {
	if c == nil || (st.Floor != nil && string(c) <= string(st.Floor)) {
		return nil
	}
	return tx.Table(table).Where("stream = ?", st.Stream).Update("floor", c).Error
}

// Append implements eventkit.Log.
func (l *Log[T]) Append(ctx context.Context, req eventkit.AppendRequest[T]) (eventkit.AppendResponse, error) {
	if err := eventkit.CheckAppend(req); err != nil {
		return eventkit.AppendResponse{}, err
	}
	body, err := l.codec.Encode(req.Value)
	if err != nil {
		return eventkit.AppendResponse{}, fmt.Errorf("ekgorm: encode: %w", err)
	}
	id := req.ID
	if id == "" {
		id = eventkit.NewID()
	}
	var resp eventkit.AppendResponse
	err = l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		st, err := lockStream(tx, l.streams, req.Stream)
		if err != nil {
			return err
		}
		var held []row
		if err := l.entries(tx, req.Stream).Select("cursor").Where("entry_id = ?", []byte(id)).Limit(1).Find(&held).Error; err != nil {
			return err
		}
		if len(held) > 0 {
			resp = eventkit.AppendResponse{ID: id, Cursor: string(held[0].Cursor), Duplicate: true}
			return nil
		}
		cursor, mint := req.Cursor, st.Mint
		if cursor == "" {
			mint++
			cursor = eventkit.EncodeUint64(uint64(mint))
		}
		if l.rules.InOrder && st.Top != nil && cursor < string(st.Top) {
			return eventkit.ErrCursorOutOfOrder
		}
		if l.rules.Unique {
			var n int64
			if err := l.entries(tx, req.Stream).Where("cursor = ?", []byte(cursor)).Count(&n).Error; err != nil {
				return err
			}
			if n > 0 {
				return eventkit.ErrCursorTaken
			}
		}
		r := row{Stream: req.Stream, EntryID: []byte(id), Cursor: []byte(cursor), Payload: body}
		if l.ttl > 0 {
			exp := time.Now().Add(l.ttl)
			r.ExpiresAt = &exp
		}
		if err := tx.Table(l.table).Create(&r).Error; err != nil {
			return err
		}
		top := st.Top
		if top == nil || cursor > string(top) {
			top = []byte(cursor)
		}
		err = tx.Table(l.streams).Where("stream = ?", req.Stream).
			Updates(map[string]any{"version": st.Version + 1, "mint": mint, "top": top}).Error
		if err != nil {
			return err
		}
		resp = eventkit.AppendResponse{ID: id, Cursor: cursor}
		return nil
	})
	if err != nil {
		return eventkit.AppendResponse{}, err
	}
	return resp, nil
}

// Read implements eventkit.Log. It reads the stream's row first, so the
// Version it returns is never newer than the entries.
func (l *Log[T]) Read(ctx context.Context, req eventkit.ReadRequest) (eventkit.ReadResponse[T], error) {
	if err := eventkit.CheckCursor(req.From); err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	limit := max(req.Limit, 1)
	db := l.db.WithContext(ctx)
	var sts []streamRow
	if err := db.Table(l.streams).Where("stream = ?", req.Stream).Limit(1).Find(&sts).Error; err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	var out eventkit.ReadResponse[T]
	if len(sts) > 0 {
		out.Version = sts[0].Version
		out.Truncated = req.From != "" && sts[0].Floor != nil && req.From <= string(sts[0].Floor)
	}
	var at, after, rest []row
	page := l.entries(db, req.Stream)
	if req.From != "" {
		if err := l.entries(db, req.Stream).Where("cursor = ?", []byte(req.From)).Order("seq").Find(&at).Error; err != nil {
			return eventkit.ReadResponse[T]{}, err
		}
		page = page.Where("cursor > ?", []byte(req.From))
	}
	if err := page.Order("cursor, seq").Limit(limit).Find(&after).Error; err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	if len(after) == limit {
		last := after[len(after)-1]
		err := l.entries(db, req.Stream).Where("cursor = ? AND seq > ?", last.Cursor, last.Seq).Order("seq").Find(&rest).Error
		if err != nil {
			return eventkit.ReadResponse[T]{}, err
		}
	}
	var err error
	out.Entries, err = l.decode(append(append(at, after...), rest...))
	return out, err
}

// Tail implements eventkit.Log.
func (l *Log[T]) Tail(ctx context.Context, req eventkit.TailRequest) (eventkit.TailResponse[T], error) {
	if req.N <= 0 {
		return eventkit.TailResponse[T]{}, nil
	}
	var rows []row
	if err := l.entries(l.db.WithContext(ctx), req.Stream).Order("cursor DESC, seq DESC").Limit(req.N).Find(&rows).Error; err != nil {
		return eventkit.TailResponse[T]{}, err
	}
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
	entries, err := l.decode(rows)
	return eventkit.TailResponse[T]{Entries: entries}, err
}

// Latest implements eventkit.Log.
func (l *Log[T]) Latest(ctx context.Context, req eventkit.LatestRequest) (eventkit.LatestResponse, error) {
	var rows []row
	if err := l.entries(l.db.WithContext(ctx), req.Stream).Select("cursor").Order("cursor DESC").Limit(1).Find(&rows).Error; err != nil {
		return eventkit.LatestResponse{}, err
	}
	if len(rows) == 0 {
		return eventkit.LatestResponse{}, nil
	}
	return eventkit.LatestResponse{Cursor: string(rows[0].Cursor)}, nil
}

// Truncate implements eventkit.Log.
func (l *Log[T]) Truncate(ctx context.Context, req eventkit.TruncateRequest) (eventkit.TruncateResponse, error) {
	if err := eventkit.CheckCursor(req.Through); err != nil {
		return eventkit.TruncateResponse{}, err
	}
	var removed int64
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		st, err := lockStream(tx, l.streams, req.Stream)
		if err != nil {
			return err
		}
		del := l.entries(tx, req.Stream)
		floor := st.Top
		if req.Through != "" {
			var last []row
			if err := l.entries(tx, req.Stream).Select("cursor").Where("cursor <= ?", []byte(req.Through)).
				Order("cursor DESC").Limit(1).Find(&last).Error; err != nil {
				return err
			}
			if len(last) == 0 {
				return nil
			}
			floor = last[0].Cursor
			del = del.Where("cursor <= ?", []byte(req.Through))
		}
		res := del.Delete(&row{})
		if res.Error != nil {
			return res.Error
		}
		removed = res.RowsAffected
		if removed == 0 {
			return nil
		}
		return raiseFloor(tx, l.streams, st, floor)
	})
	if err != nil {
		return eventkit.TruncateResponse{}, err
	}
	return eventkit.TruncateResponse{Removed: int(removed)}, nil
}

// Wait implements eventkit.Log.
func (l *Log[T]) Wait(ctx context.Context, req eventkit.WaitRequest) (eventkit.WaitResponse, error) {
	tick := time.NewTicker(l.poll)
	defer tick.Stop()
	for {
		var sts []streamRow
		err := l.db.WithContext(ctx).Table(l.streams).Select("version").Where("stream = ?", req.Stream).Limit(1).Find(&sts).Error
		if err != nil {
			if ctx.Err() != nil {
				return eventkit.WaitResponse{}, ctx.Err()
			}
			return eventkit.WaitResponse{}, err
		}
		if len(sts) > 0 && sts[0].Version > req.After {
			return eventkit.WaitResponse{Version: sts[0].Version}, nil
		}
		select {
		case <-ctx.Done():
			return eventkit.WaitResponse{}, ctx.Err()
		case <-tick.C:
		}
	}
}

func (l *Log[T]) decode(rows []row) ([]eventkit.Entry[T], error) {
	if len(rows) == 0 {
		return nil, nil
	}
	out := make([]eventkit.Entry[T], 0, len(rows))
	for _, r := range rows {
		v, err := l.codec.Decode(r.Payload)
		if err != nil {
			return nil, fmt.Errorf("ekgorm: decode row %d: %w", r.Seq, err)
		}
		out = append(out, eventkit.Entry[T]{ID: string(r.EntryID), Cursor: string(r.Cursor), Value: v})
	}
	return out, nil
}

var _ eventkit.Log[int] = (*Log[int])(nil)

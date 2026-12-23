package ekredis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/panyam/eventkit"
)

// Log is an eventkit.Log on Redis Streams. Each stream S has three keys,
// all with the hash tag {S} so they share a cluster slot:
//
//   - "<Prefix>:log:{S}" is the Redis stream. Cursor C is entry ID "C-1".
//   - "<Prefix>:log-top:{S}" holds the highest cursor ever appended.
//   - "<Prefix>:log-floor:{S}" holds the newest cursor removed by
//     trimming or Truncate.
//
// Caller cursors must increase within a stream, because a Redis stream
// can't take an ID below its last one. Append rejects a cursor at or
// below the stream's top. Minted cursors count 1, 2, 3, … per stream.
// Truncating a whole stream keeps its top, so later cursors still
// increase.
//
// Cursors go through Lua numbers, which hold integers exactly up to 2^53.
type Log[T any] struct {
	opts  Options
	codec Codec[T]
	max   int64
	step  time.Duration
}

// LogOptions configures a Log.
type LogOptions[T any] struct {
	// MaxPerStream caps each stream's length. Append trims the oldest
	// entries past it. 0 keeps them all.
	MaxPerStream int64

	// Codec encodes values. The default is JSONCodec.
	Codec Codec[T]

	// WaitStep bounds each blocking XREAD inside Wait, so Wait notices a
	// cancelled context within one step. The default is one second.
	WaitStep time.Duration
}

// NewLog returns a Log on opts.Client.
func NewLog[T any](opts Options, lopts LogOptions[T]) (*Log[T], error) {
	if opts.Client == nil {
		return nil, errors.New("ekredis.NewLog: Options.Client is required")
	}
	if lopts.Codec == nil {
		lopts.Codec = JSONCodec[T]{}
	}
	if lopts.WaitStep <= 0 {
		lopts.WaitStep = time.Second
	}
	return &Log[T]{opts: opts.withDefaults(), codec: lopts.Codec, max: lopts.MaxPerStream, step: lopts.WaitStep}, nil
}

func (l *Log[T]) keys(stream string) (log, top, floor string) {
	tag := "{" + stream + "}"
	p := l.opts.Prefix
	return p + ":log:" + tag, p + ":log-top:" + tag, p + ":log-floor:" + tag
}

// appendScript checks or mints the cursor, adds the entry, and trims to
// the cap, recording the newest trimmed cursor as the floor.
var appendScript = redis.NewScript(`
local top = tonumber(redis.call('GET', KEYS[2]) or '0')
local n
if ARGV[1] == '' then
  n = top + 1
else
  n = tonumber(ARGV[1])
  if n <= top then
    return redis.error_reply('eventkit: cursor ' .. ARGV[1] .. ' is not after ' .. string.format('%.0f', top))
  end
end
local c = string.format('%.0f', n)
redis.call('SET', KEYS[2], c)
redis.call('XADD', KEYS[1], c .. '-1', 'v', ARGV[2])
local max = tonumber(ARGV[3])
if max > 0 then
  local len = redis.call('XLEN', KEYS[1])
  if len > max then
    local gone = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', len - max)
    redis.call('SET', KEYS[3], string.match(gone[#gone][1], '^(%d+)'))
    redis.call('XTRIM', KEYS[1], 'MAXLEN', max)
  end
end
return c
`)

// truncateScript removes entries through a cursor and records the newest
// removed cursor as the floor. An empty cursor deletes the stream and
// its floor, and keeps its top.
var truncateScript = redis.NewScript(`
if ARGV[1] == '' then
  local len = redis.call('XLEN', KEYS[1])
  redis.call('DEL', KEYS[1], KEYS[2])
  return len
end
local last = redis.call('XREVRANGE', KEYS[1], ARGV[1] .. '-1', '-', 'COUNT', 1)
if #last == 0 then
  return 0
end
redis.call('SET', KEYS[2], string.match(last[1][1], '^(%d+)'))
return redis.call('XTRIM', KEYS[1], 'MINID', string.format('%.0f', tonumber(ARGV[1]) + 1))
`)

// Append implements eventkit.Log.
func (l *Log[T]) Append(ctx context.Context, req eventkit.AppendRequest[T]) (eventkit.AppendResponse, error) {
	if _, err := eventkit.ParseCursor(req.Cursor); err != nil {
		return eventkit.AppendResponse{}, err
	}
	body, err := l.codec.Encode(req.Value)
	if err != nil {
		return eventkit.AppendResponse{}, fmt.Errorf("ekredis: encode: %w", err)
	}
	log, top, floor := l.keys(req.Stream)
	c, err := appendScript.Run(ctx, l.opts.Client, []string{log, top, floor}, req.Cursor, body, l.max).Text()
	if err != nil {
		return eventkit.AppendResponse{}, err
	}
	return eventkit.AppendResponse{Cursor: c}, nil
}

// Read implements eventkit.Log.
func (l *Log[T]) Read(ctx context.Context, req eventkit.ReadRequest) (eventkit.ReadResponse[T], error) {
	after, err := eventkit.ParseCursor(req.After)
	if err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	limit := int64(req.Limit)
	if limit <= 0 {
		limit = 1
	}
	start := "-"
	if req.After != "" {
		start = eventkit.FormatCursor(after+1) + "-0"
	}
	log, _, floorKey := l.keys(req.Stream)
	var floorCmd *redis.StringCmd
	var rangeCmd, lastCmd *redis.XMessageSliceCmd
	_, err = l.opts.Client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		floorCmd = p.Get(ctx, floorKey)
		rangeCmd = p.XRangeN(ctx, log, start, "+", limit)
		lastCmd = p.XRevRangeN(ctx, log, "+", "-", 1)
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return eventkit.ReadResponse[T]{}, err
	}
	out := eventkit.ReadResponse[T]{Next: req.After}
	if out.Entries, err = l.decode(rangeCmd.Val()); err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	if n := len(out.Entries); n > 0 {
		out.Next = out.Entries[n-1].Cursor
	} else if last := lastCmd.Val(); len(last) > 0 {
		out.Next = cursorOf(last[0].ID)
	}
	if req.After != "" {
		if f, err := floorCmd.Int64(); err == nil && after <= f {
			out.Truncated = true
		}
	}
	return out, nil
}

// Tail implements eventkit.Log.
func (l *Log[T]) Tail(ctx context.Context, req eventkit.TailRequest) (eventkit.TailResponse[T], error) {
	if req.N <= 0 {
		return eventkit.TailResponse[T]{}, nil
	}
	log, _, _ := l.keys(req.Stream)
	msgs, err := l.opts.Client.XRevRangeN(ctx, log, "+", "-", int64(req.N)).Result()
	if err != nil {
		return eventkit.TailResponse[T]{}, err
	}
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	entries, err := l.decode(msgs)
	return eventkit.TailResponse[T]{Entries: entries}, err
}

// Latest implements eventkit.Log.
func (l *Log[T]) Latest(ctx context.Context, req eventkit.LatestRequest) (eventkit.LatestResponse, error) {
	log, _, _ := l.keys(req.Stream)
	msgs, err := l.opts.Client.XRevRangeN(ctx, log, "+", "-", 1).Result()
	if err != nil || len(msgs) == 0 {
		return eventkit.LatestResponse{}, err
	}
	return eventkit.LatestResponse{Cursor: cursorOf(msgs[0].ID)}, nil
}

// Truncate implements eventkit.Log.
func (l *Log[T]) Truncate(ctx context.Context, req eventkit.TruncateRequest) (eventkit.TruncateResponse, error) {
	if _, err := eventkit.ParseCursor(req.Through); err != nil {
		return eventkit.TruncateResponse{}, err
	}
	log, _, floor := l.keys(req.Stream)
	n, err := truncateScript.Run(ctx, l.opts.Client, []string{log, floor}, req.Through).Int()
	if err != nil {
		return eventkit.TruncateResponse{}, err
	}
	return eventkit.TruncateResponse{Removed: n}, nil
}

// Wait implements eventkit.Log. It blocks in XREAD steps of WaitStep.
func (l *Log[T]) Wait(ctx context.Context, req eventkit.WaitRequest) (eventkit.WaitResponse, error) {
	if _, err := eventkit.ParseCursor(req.After); err != nil {
		return eventkit.WaitResponse{}, err
	}
	log, _, _ := l.keys(req.Stream)
	from := "0-0"
	if req.After != "" {
		from = req.After + "-1"
	}
	for {
		if err := ctx.Err(); err != nil {
			return eventkit.WaitResponse{}, err
		}
		step := l.step
		if dl, ok := ctx.Deadline(); ok {
			step = min(step, time.Until(dl))
			if step < time.Millisecond {
				step = time.Millisecond
			}
		}
		res, err := l.opts.Client.XRead(ctx, &redis.XReadArgs{Streams: []string{log, from}, Count: 1, Block: step}).Result()
		switch {
		case errors.Is(err, redis.Nil):
			continue
		case err != nil:
			if ctx.Err() != nil {
				return eventkit.WaitResponse{}, ctx.Err()
			}
			return eventkit.WaitResponse{}, err
		case len(res) > 0 && len(res[0].Messages) > 0:
			latest, err := l.Latest(ctx, eventkit.LatestRequest{Stream: req.Stream})
			if err != nil {
				return eventkit.WaitResponse{}, err
			}
			if latest.Cursor == "" {
				// Truncated between XREAD and Latest. Keep waiting.
				continue
			}
			return eventkit.WaitResponse{Latest: latest.Cursor}, nil
		}
	}
}

// ProvidesCursor implements eventkit.CursorProvidingStore. The Log mints
// for every stream.
func (l *Log[T]) ProvidesCursor(string) bool { return true }

func (l *Log[T]) decode(msgs []redis.XMessage) ([]eventkit.Entry[T], error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]eventkit.Entry[T], 0, len(msgs))
	for _, m := range msgs {
		raw, _ := m.Values["v"].(string)
		v, err := l.codec.Decode([]byte(raw))
		if err != nil {
			return nil, fmt.Errorf("ekredis: decode entry %s: %w", m.ID, err)
		}
		out = append(out, eventkit.Entry[T]{Cursor: cursorOf(m.ID), Value: v})
	}
	return out, nil
}

// cursorOf turns entry ID "C-1" into cursor "C".
func cursorOf(id string) string {
	c, _, _ := strings.Cut(id, "-")
	return c
}

var (
	_ eventkit.Log[int]             = (*Log[int])(nil)
	_ eventkit.CursorProvidingStore = (*Log[int])(nil)
)

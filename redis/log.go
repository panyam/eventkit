package ekredis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/panyam/eventkit"
)

// Log is an eventkit.Log on Redis. Each stream S has four keys and a
// channel, all with the hash tag {S} so they share a cluster slot:
//
//   - "<Prefix>:log:{S}" is a sorted set with every score 0, so it sorts
//     by member bytes. A member is cursor NUL seq NUL id, where seq is
//     the stream's Version at the Append. Equal cursors then keep append
//     order, and ZRANGEBYLEX reads by cursor.
//   - "<Prefix>:log-ids:{S}" maps each kept ID to its member.
//   - "<Prefix>:log-vals:{S}" maps each kept ID to its encoded value.
//   - "<Prefix>:log-meta:{S}" holds version, top (the highest cursor the
//     stream has held), floor (the highest cursor removed) and mint.
//   - Append publishes the new Version on "<Prefix>:log-wake:{S}".
//
// Each method that writes or needs a consistent view runs one Lua script.
// Wait subscribes to the channel, then checks the Version.
type Log[T any] struct {
	opts  Options
	codec Codec[T]
	max   int64
	step  time.Duration
	rules eventkit.Rules
}

// LogOptions configures a Log.
type LogOptions[T any] struct {
	// MaxPerStream caps each stream's length. Append removes the lowest
	// cursors past it. 0 keeps them all.
	MaxPerStream int64

	// Rules are the cursor checks Append runs.
	Rules eventkit.Rules

	// Codec encodes values. The default is JSONCodec.
	Codec Codec[T]

	// WaitStep bounds each block inside Wait. Wait rechecks the Version
	// after each step, so a lost publish costs at most one step. The
	// default is one second.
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
	return &Log[T]{opts: opts.withDefaults(), codec: lopts.Codec, max: lopts.MaxPerStream, step: lopts.WaitStep, rules: lopts.Rules}, nil
}

// Rules implements eventkit.Log.
func (l *Log[T]) Rules() eventkit.Rules { return l.rules }

type streamKeys struct{ set, ids, vals, meta, wake string }

func (l *Log[T]) keys(stream string) streamKeys {
	tag := "{" + stream + "}"
	p := l.opts.Prefix
	return streamKeys{
		set:  p + ":log:" + tag,
		ids:  p + ":log-ids:" + tag,
		vals: p + ":log-vals:" + tag,
		meta: p + ":log-meta:" + tag,
		wake: p + ":log-wake:" + tag,
	}
}

// luaHelpers compare bytes, since Lua's < follows the server's locale,
// and split members.
const luaHelpers = `
local function lt(a, b)
  local n = math.min(#a, #b)
  for i = 1, n do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then return x < y end
  end
  return #a < #b
end
local function cursorOf(m)
  return string.sub(m, 1, string.find(m, '\0', 1, true) - 1)
end
local function idOf(m)
  local i = string.find(m, '\0', 1, true)
  local j = string.find(m, '\0', i + 1, true)
  return string.sub(m, j + 1)
end
local function raiseFloor(meta, c)
  local f = redis.call('HGET', meta, 'floor')
  if not f or lt(f, c) then
    redis.call('HSET', meta, 'floor', c)
  end
end
local function drop(keys, members)
  for _, m in ipairs(members) do
    local id = idOf(m)
    redis.call('ZREM', keys[1], m)
    redis.call('HDEL', keys[2], id)
    redis.call('HDEL', keys[3], id)
  end
end
`

const (
	errOutOfOrder = "EVENTKIT_CURSOR_OUT_OF_ORDER"
	errTaken      = "EVENTKIT_CURSOR_TAKEN"
)

// appendScript: KEYS set, ids, vals, meta. ARGV id, cursor, value, max,
// inOrder, unique, channel. Returns {duplicate, cursor}.
var appendScript = redis.NewScript(luaHelpers + `
local held = redis.call('HGET', KEYS[2], ARGV[1])
if held then
  return {1, cursorOf(held)}
end
local cursor = ARGV[2]
local mint
if cursor == '' then
  mint = tonumber(redis.call('HGET', KEYS[4], 'mint') or '0') + 1
  cursor = string.format('%020d', mint)
end
local top = redis.call('HGET', KEYS[4], 'top')
if ARGV[5] == '1' and top and lt(cursor, top) then
  return redis.error_reply('` + errOutOfOrder + `')
end
if ARGV[6] == '1' then
  local hit = redis.call('ZRANGEBYLEX', KEYS[1], '[' .. cursor .. '\0', '(' .. cursor .. '\1', 'LIMIT', 0, 1)
  if #hit > 0 then
    return redis.error_reply('` + errTaken + `')
  end
end
local version = redis.call('HINCRBY', KEYS[4], 'version', 1)
local member = cursor .. '\0' .. string.format('%020d', version) .. '\0' .. ARGV[1]
redis.call('ZADD', KEYS[1], 0, member)
redis.call('HSET', KEYS[2], ARGV[1], member)
redis.call('HSET', KEYS[3], ARGV[1], ARGV[3])
if mint then
  redis.call('HSET', KEYS[4], 'mint', mint)
end
if not top or lt(top, cursor) then
  redis.call('HSET', KEYS[4], 'top', cursor)
end
local max = tonumber(ARGV[4])
if max > 0 then
  local over = redis.call('ZCARD', KEYS[1]) - max
  if over > 0 then
    local gone = redis.call('ZRANGE', KEYS[1], 0, over - 1)
    drop(KEYS, gone)
    raiseFloor(KEYS[4], cursorOf(gone[#gone]))
  end
end
redis.call('PUBLISH', ARGV[7], version)
return {0, cursor}
`)

// readScript: KEYS set, vals, meta. ARGV from, limit. Returns {version,
// floor or empty, members, values}. It reads in batches until the page is
// full and the last cursor's entries are all in.
var readScript = redis.NewScript(luaHelpers + `
local meta = redis.call('HMGET', KEYS[3], 'version', 'floor')
local from = ARGV[1]
local limit = tonumber(ARGV[2])
local min = '-'
if from ~= '' then
  min = '[' .. from
end
local out, ids = {}, {}
local counted, last, offset, batch = 0, nil, 0, limit + 16
while true do
  local ms = redis.call('ZRANGEBYLEX', KEYS[1], min, '+', 'LIMIT', offset, batch)
  local full = false
  for _, m in ipairs(ms) do
    local c = cursorOf(m)
    if counted >= limit and c ~= last then
      full = true
      break
    end
    out[#out + 1] = m
    ids[#ids + 1] = idOf(m)
    last = c
    if from == '' or c ~= from then
      counted = counted + 1
    end
  end
  if full or #ms < batch then
    break
  end
  offset = offset + #ms
end
local vals = {}
for i, id in ipairs(ids) do
  vals[i] = redis.call('HGET', KEYS[2], id)
end
return {meta[1] or '0', meta[2] or '', out, vals}
`)

// tailScript: KEYS set, vals. ARGV n. Returns {members, values}, newest
// first.
var tailScript = redis.NewScript(luaHelpers + `
local ms = redis.call('ZREVRANGEBYLEX', KEYS[1], '+', '-', 'LIMIT', 0, tonumber(ARGV[1]))
local vals = {}
for i, m in ipairs(ms) do
  vals[i] = redis.call('HGET', KEYS[2], idOf(m))
end
return {ms, vals}
`)

// truncateScript: KEYS set, ids, vals, meta. ARGV through. Removes
// members with a cursor <= through, or all of them when through is empty,
// and raises the floor. A whole-stream truncate raises it to the top.
var truncateScript = redis.NewScript(luaHelpers + `
local gone
if ARGV[1] == '' then
  gone = redis.call('ZRANGE', KEYS[1], 0, -1)
else
  gone = redis.call('ZRANGEBYLEX', KEYS[1], '-', '(' .. ARGV[1] .. '\1')
end
if #gone == 0 then
  return 0
end
drop(KEYS, gone)
if ARGV[1] == '' then
  raiseFloor(KEYS[4], redis.call('HGET', KEYS[4], 'top'))
else
  raiseFloor(KEYS[4], cursorOf(gone[#gone]))
end
return #gone
`)

// Append implements eventkit.Log.
func (l *Log[T]) Append(ctx context.Context, req eventkit.AppendRequest[T]) (eventkit.AppendResponse, error) {
	if err := eventkit.CheckAppend(req); err != nil {
		return eventkit.AppendResponse{}, err
	}
	body, err := l.codec.Encode(req.Value)
	if err != nil {
		return eventkit.AppendResponse{}, fmt.Errorf("ekredis: encode: %w", err)
	}
	id := req.ID
	if id == "" {
		id = eventkit.NewID()
	}
	k := l.keys(req.Stream)
	res, err := appendScript.Run(ctx, l.opts.Client, []string{k.set, k.ids, k.vals, k.meta},
		id, req.Cursor, body, l.max, flag(l.rules.InOrder), flag(l.rules.Unique), k.wake).Slice()
	switch {
	case err != nil && strings.Contains(err.Error(), errOutOfOrder):
		return eventkit.AppendResponse{}, eventkit.ErrCursorOutOfOrder
	case err != nil && strings.Contains(err.Error(), errTaken):
		return eventkit.AppendResponse{}, eventkit.ErrCursorTaken
	case err != nil:
		return eventkit.AppendResponse{}, err
	}
	dup, _ := res[0].(int64)
	cursor, _ := res[1].(string)
	return eventkit.AppendResponse{ID: id, Cursor: cursor, Duplicate: dup == 1}, nil
}

// Read implements eventkit.Log.
func (l *Log[T]) Read(ctx context.Context, req eventkit.ReadRequest) (eventkit.ReadResponse[T], error) {
	if err := eventkit.CheckCursor(req.From); err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	k := l.keys(req.Stream)
	res, err := readScript.Run(ctx, l.opts.Client, []string{k.set, k.vals, k.meta}, req.From, max(req.Limit, 1)).Slice()
	if err != nil {
		return eventkit.ReadResponse[T]{}, err
	}
	var out eventkit.ReadResponse[T]
	version, _ := res[0].(string)
	if out.Version, err = strconv.ParseInt(version, 10, 64); err != nil {
		return eventkit.ReadResponse[T]{}, fmt.Errorf("ekredis: version %q: %w", version, err)
	}
	if floor, _ := res[1].(string); req.From != "" && floor != "" && req.From <= floor {
		out.Truncated = true
	}
	members, _ := res[2].([]any)
	vals, _ := res[3].([]any)
	out.Entries, err = l.decode(members, vals)
	return out, err
}

// Tail implements eventkit.Log.
func (l *Log[T]) Tail(ctx context.Context, req eventkit.TailRequest) (eventkit.TailResponse[T], error) {
	if req.N <= 0 {
		return eventkit.TailResponse[T]{}, nil
	}
	k := l.keys(req.Stream)
	res, err := tailScript.Run(ctx, l.opts.Client, []string{k.set, k.vals}, req.N).Slice()
	if err != nil {
		return eventkit.TailResponse[T]{}, err
	}
	members, _ := res[0].([]any)
	vals, _ := res[1].([]any)
	entries, err := l.decode(members, vals)
	for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
		entries[i], entries[j] = entries[j], entries[i]
	}
	return eventkit.TailResponse[T]{Entries: entries}, err
}

// Latest implements eventkit.Log.
func (l *Log[T]) Latest(ctx context.Context, req eventkit.LatestRequest) (eventkit.LatestResponse, error) {
	ms, err := l.opts.Client.ZRevRangeByLex(ctx, l.keys(req.Stream).set, &redis.ZRangeBy{Max: "+", Min: "-", Count: 1}).Result()
	if err != nil || len(ms) == 0 {
		return eventkit.LatestResponse{}, err
	}
	cursor, _, _ := splitMember(ms[0])
	return eventkit.LatestResponse{Cursor: cursor}, nil
}

// Truncate implements eventkit.Log.
func (l *Log[T]) Truncate(ctx context.Context, req eventkit.TruncateRequest) (eventkit.TruncateResponse, error) {
	if err := eventkit.CheckCursor(req.Through); err != nil {
		return eventkit.TruncateResponse{}, err
	}
	k := l.keys(req.Stream)
	n, err := truncateScript.Run(ctx, l.opts.Client, []string{k.set, k.ids, k.vals, k.meta}, req.Through).Int()
	if err != nil {
		return eventkit.TruncateResponse{}, err
	}
	return eventkit.TruncateResponse{Removed: n}, nil
}

// Wait implements eventkit.Log. It subscribes to the stream's channel
// before it checks the Version, so an Append between the two still wakes
// it.
func (l *Log[T]) Wait(ctx context.Context, req eventkit.WaitRequest) (eventkit.WaitResponse, error) {
	k := l.keys(req.Stream)
	sub := l.opts.Client.Subscribe(ctx, k.wake)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		if ctx.Err() != nil {
			return eventkit.WaitResponse{}, ctx.Err()
		}
		return eventkit.WaitResponse{}, err
	}
	wake := sub.Channel()
	tick := time.NewTicker(l.step)
	defer tick.Stop()
	for {
		v, err := l.opts.Client.HGet(ctx, k.meta, "version").Int64()
		switch {
		case errors.Is(err, redis.Nil):
			v = 0
		case err != nil:
			if ctx.Err() != nil {
				return eventkit.WaitResponse{}, ctx.Err()
			}
			return eventkit.WaitResponse{}, err
		}
		if v > req.After {
			return eventkit.WaitResponse{Version: v}, nil
		}
		select {
		case <-ctx.Done():
			return eventkit.WaitResponse{}, ctx.Err()
		case <-wake:
		case <-tick.C:
		}
	}
}

func (l *Log[T]) decode(members, vals []any) ([]eventkit.Entry[T], error) {
	if len(members) == 0 {
		return nil, nil
	}
	out := make([]eventkit.Entry[T], 0, len(members))
	for i, m := range members {
		ms, _ := m.(string)
		cursor, _, id := splitMember(ms)
		var raw string
		if i < len(vals) {
			raw, _ = vals[i].(string)
		}
		v, err := l.codec.Decode([]byte(raw))
		if err != nil {
			return nil, fmt.Errorf("ekredis: decode entry %q: %w", id, err)
		}
		out = append(out, eventkit.Entry[T]{ID: id, Cursor: cursor, Value: v})
	}
	return out, nil
}

// splitMember splits a sorted-set member into cursor, seq and ID.
func splitMember(m string) (cursor, seq, id string) {
	cursor, rest, _ := strings.Cut(m, "\x00")
	seq, id, _ = strings.Cut(rest, "\x00")
	return cursor, seq, id
}

func flag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

var _ eventkit.Log[int] = (*Log[int])(nil)

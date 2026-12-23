package eventkit

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Cursors compare as bytes, so "10" sorts before "9". The encoders here
// pad numbers to a fixed width, which makes byte order match numeric
// order. A writer that picks cursors, or a layer above the Log that picks
// them for it, uses these. Minted cursors use EncodeUint64 too.

// cursorDigits is the width of an encoded uint64: len("18446744073709551615").
const cursorDigits = 20

// ErrNotEncoded is returned by DecodeUint64 and DecodeTime for a cursor
// the matching encoder didn't produce.
var ErrNotEncoded = errors.New("eventkit: cursor is not a 20-digit encoded number")

// EncodeUint64 returns n as 20 zero-padded decimal digits. Two encoded
// values compare as bytes the way the numbers compare.
func EncodeUint64(n uint64) string {
	return fmt.Sprintf("%0*d", cursorDigits, n)
}

// DecodeUint64 reverses EncodeUint64.
func DecodeUint64(c string) (uint64, error) {
	if len(c) != cursorDigits {
		return 0, ErrNotEncoded
	}
	n, err := strconv.ParseUint(c, 10, 64)
	if err != nil {
		return 0, ErrNotEncoded
	}
	return n, nil
}

// EncodeTime returns t's Unix time in nanoseconds through EncodeUint64.
// A time before 1970 encodes as 0. Clocks on different machines disagree,
// so a stream with time cursors from several writers needs readers that
// resume from some way back (see Log).
func EncodeTime(t time.Time) string {
	n := t.UnixNano()
	if n < 0 {
		n = 0
	}
	return EncodeUint64(uint64(n))
}

// DecodeTime reverses EncodeTime, in UTC.
func DecodeTime(c string) (time.Time, error) {
	n, err := DecodeUint64(c)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, int64(n)).UTC(), nil
}

package batch

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cursor values must round-trip through the control store (stored as TEXT)
// without losing their SQL type, so that resumed runs bind the correct
// parameter type. Encoding is "<type>:<value>".

// Normalize collapses driver-specific scan types to the four supported ones.
func Normalize(v any) any {
	switch t := v.(type) {
	case int:
		return int64(t)
	case int32:
		return int64(t)
	case float32:
		return float64(t)
	case []byte:
		return string(t)
	default:
		return v
	}
}

// Encode serializes a cursor value for checkpoint storage.
func Encode(v any) (string, error) {
	switch t := Normalize(v).(type) {
	case int64:
		return "i:" + strconv.FormatInt(t, 10), nil
	case string:
		return "s:" + t, nil
	case float64:
		return "f:" + strconv.FormatFloat(t, 'g', -1, 64), nil
	case time.Time:
		return "t:" + t.Format(time.RFC3339Nano), nil
	default:
		return "", fmt.Errorf("unsupported cursor type %T (use an integer, text, uuid, float, or timestamp column)", v)
	}
}

// Decode restores a cursor value from checkpoint storage.
func Decode(s string) (any, error) {
	kind, val, ok := strings.Cut(s, ":")
	if !ok {
		return nil, fmt.Errorf("malformed cursor %q", s)
	}

	switch kind {
	case "i":
		return strconv.ParseInt(val, 10, 64)
	case "s":
		return val, nil
	case "f":
		return strconv.ParseFloat(val, 64)
	case "t":
		return time.Parse(time.RFC3339Nano, val)
	default:
		return nil, fmt.Errorf("unknown cursor kind %q", kind)
	}
}

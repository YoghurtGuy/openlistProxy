package proxy

import (
	"errors"
	"strconv"
	"strings"
)

var (
	ErrUnsatisfiableRange = errors.New("requested range not satisfiable")
	ErrInvalidRange       = errors.New("invalid range header")
	ErrMultiRange         = errors.New("multipart ranges not supported")
)

// ByteRange represents an inclusive byte range [Start, End].
type ByteRange struct {
	Start int64
	End   int64
}

// Length returns the number of bytes covered by the range.
func (r ByteRange) Length() int64 {
	return r.End - r.Start + 1
}

// ParseRange parses an HTTP Range header against a known totalSize.
// Returns (range, true, nil) for a valid single byte range,
// (_, false, nil) when no Range header is present or the unit is not "bytes",
// or an error (ErrUnsatisfiableRange / ErrInvalidRange / ErrMultiRange).
func ParseRange(header string, totalSize int64) (ByteRange, bool, error) {
	header = strings.TrimSpace(header)
	if header == "" {
		return ByteRange{}, false, nil
	}
	const prefix = "bytes="
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ByteRange{}, false, nil
	}
	spec := strings.TrimSpace(header[len(prefix):])
	if spec == "" {
		return ByteRange{}, false, ErrInvalidRange
	}
	if strings.Contains(spec, ",") {
		return ByteRange{}, false, ErrMultiRange
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return ByteRange{}, false, ErrInvalidRange
	}
	startStr := strings.TrimSpace(spec[:dash])
	endStr := strings.TrimSpace(spec[dash+1:])

	if totalSize <= 0 {
		return ByteRange{}, false, ErrUnsatisfiableRange
	}

	// Suffix byte range: "-N"
	if startStr == "" {
		if endStr == "" {
			return ByteRange{}, false, ErrInvalidRange
		}
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix < 0 {
			return ByteRange{}, false, ErrInvalidRange
		}
		if suffix == 0 {
			return ByteRange{}, false, ErrUnsatisfiableRange
		}
		if suffix > totalSize {
			suffix = totalSize
		}
		return ByteRange{
			Start: totalSize - suffix,
			End:   totalSize - 1,
		}, true, nil
	}

	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return ByteRange{}, false, ErrInvalidRange
	}
	if start >= totalSize {
		return ByteRange{}, false, ErrUnsatisfiableRange
	}

	// Open-ended byte range: "N-"
	if endStr == "" {
		return ByteRange{
			Start: start,
			End:   totalSize - 1,
		}, true, nil
	}

	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < 0 {
		return ByteRange{}, false, ErrInvalidRange
	}
	if end < start {
		return ByteRange{}, false, ErrInvalidRange
	}
	if end >= totalSize {
		end = totalSize - 1
	}
	return ByteRange{
		Start: start,
		End:   end,
	}, true, nil
}

// ParseRangeStartHint extracts the starting offset from a Range header without knowing totalSize.
// Returns (0, true) when there is no Range header (full request starting at byte 0),
// and (_, false) for suffix ranges ("bytes=-N") or invalid headers that require metadata probing first.
func ParseRangeStartHint(header string) (int64, bool) {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0, true
	}
	const prefix = "bytes="
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return 0, true
	}
	spec := strings.TrimSpace(header[len(prefix):])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, true
	}
	dash := strings.IndexByte(spec, '-')
	if dash <= 0 {
		return 0, false
	}
	startStr := strings.TrimSpace(spec[:dash])
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return 0, false
	}
	return start, true
}

// ParseContentRange parses an HTTP Content-Range response header like "bytes 0-1023/2048" or "bytes */2048".
func ParseContentRange(header string) (start, end, total int64, ok bool) {
	header = strings.TrimSpace(header)
	const prefix = "bytes "
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return 0, 0, -1, false
	}
	rest := strings.TrimSpace(header[len(prefix):])
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return 0, 0, -1, false
	}
	rangePart := strings.TrimSpace(rest[:slash])
	totalPart := strings.TrimSpace(rest[slash+1:])

	if totalPart == "*" {
		total = -1
	} else {
		t, err := strconv.ParseInt(totalPart, 10, 64)
		if err != nil || t < 0 {
			return 0, 0, -1, false
		}
		total = t
	}

	if rangePart == "*" {
		return -1, -1, total, true
	}
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 {
		return 0, 0, -1, false
	}
	s, err1 := strconv.ParseInt(strings.TrimSpace(rangePart[:dash]), 10, 64)
	e, err2 := strconv.ParseInt(strings.TrimSpace(rangePart[dash+1:]), 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s {
		return 0, 0, -1, false
	}
	return s, e, total, true
}

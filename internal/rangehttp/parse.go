package rangehttp

import (
	"fmt"
	"strconv"
	"strings"
)

// parseContentRange parses "bytes <start>-<end>/<total>" where total is a
// non-negative integer.
func parseContentRange(header string) (start, end, total int64, err error) {
	h := strings.TrimSpace(header)
	if !strings.HasPrefix(h, "bytes ") {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rest := strings.TrimSpace(strings.TrimPrefix(h, "bytes "))
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rangePart := rest[:slash]
	totalPart := rest[slash+1:]
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 || dash == len(rangePart)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	start, err = strconv.ParseInt(rangePart[:dash], 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range start in %q", header)
	}
	end, err = strconv.ParseInt(rangePart[dash+1:], 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range end in %q", header)
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= 0 || end >= total {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range total in %q", header)
	}
	return start, end, total, nil
}

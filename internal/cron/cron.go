package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Expr represents a standard 5-field cron expression: minute hour dom month dow.
type Expr struct {
	Raw    string
	Minute [60]bool
	Hour   [24]bool
	DOM    [32]bool
	Month  [13]bool
	DOW    [7]bool
}

// Parse parses a standard 5-field cron expression.
func Parse(raw string) (*Expr, error) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron expression must have 5 fields, got %d: %q", len(fields), raw)
	}
	e := &Expr{Raw: raw}
	if err := parseField(fields[0], 0, 59, e.Minute[:]); err != nil {
		return nil, fmt.Errorf("minute field: %w", err)
	}
	if err := parseField(fields[1], 0, 23, e.Hour[:]); err != nil {
		return nil, fmt.Errorf("hour field: %w", err)
	}
	if err := parseField(fields[2], 1, 31, e.DOM[:]); err != nil {
		return nil, fmt.Errorf("dom field: %w", err)
	}
	if err := parseField(fields[3], 1, 12, e.Month[:]); err != nil {
		return nil, fmt.Errorf("month field: %w", err)
	}
	if err := parseDOW(fields[4], e.DOW[:]); err != nil {
		return nil, fmt.Errorf("dow field: %w", err)
	}
	return e, nil
}

// Matches reports whether t matches the cron schedule (at minute precision).
func (e *Expr) Matches(t time.Time) bool {
	return e.Minute[t.Minute()] &&
		e.Hour[t.Hour()] &&
		e.DOM[t.Day()] &&
		e.Month[int(t.Month())] &&
		e.DOW[int(t.Weekday())]
}

// Next returns the next matching time strictly after from (truncated to minute).
func (e *Expr) Next(from time.Time) time.Time {
	t := from.Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0)
	for !t.After(limit) {
		if e.Matches(t) {
			return t
		}
		t = t.Add(time.Minute)
	}
	return time.Time{}
}

func parseDOW(field string, dst []bool) error {
	var tmp [8]bool
	if err := parseField(field, 0, 7, tmp[:]); err != nil {
		return err
	}
	for i := 0; i < 7; i++ {
		dst[i] = tmp[i]
	}
	if tmp[7] {
		dst[0] = true
	}
	return nil
}

func parseField(field string, minVal, maxVal int, dst []bool) error {
	for _, part := range strings.Split(field, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return fmt.Errorf("empty token in %q", field)
		}
		step := 1
		rangePart := part
		if strings.Contains(part, "/") {
			segs := strings.Split(part, "/")
			if len(segs) != 2 {
				return fmt.Errorf("invalid step in %q", part)
			}
			var err error
			step, err = strconv.Atoi(segs[1])
			if err != nil || step <= 0 {
				return fmt.Errorf("invalid step value %q", segs[1])
			}
			rangePart = segs[0]
		}
		start, end := minVal, maxVal
		switch {
		case rangePart == "*":
		case strings.Contains(rangePart, "-"):
			bounds := strings.Split(rangePart, "-")
			if len(bounds) != 2 {
				return fmt.Errorf("invalid range %q", rangePart)
			}
			var err error
			start, err = strconv.Atoi(bounds[0])
			if err != nil {
				return fmt.Errorf("invalid range start %q", bounds[0])
			}
			end, err = strconv.Atoi(bounds[1])
			if err != nil {
				return fmt.Errorf("invalid range end %q", bounds[1])
			}
		default:
			val, err := strconv.Atoi(rangePart)
			if err != nil {
				return fmt.Errorf("invalid number %q", rangePart)
			}
			start = val
			if !strings.Contains(part, "/") {
				end = val
			}
		}
		if start < minVal || end > maxVal || start > end {
			return fmt.Errorf("out of range [%d..%d]: %q", minVal, maxVal, part)
		}
		for v := start; v <= end; v += step {
			dst[v] = true
			if step > end-v {
				break
			}
		}
	}
	return nil
}

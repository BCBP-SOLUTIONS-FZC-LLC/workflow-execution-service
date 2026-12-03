package domain

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"
)

var isoDurationRe = regexp.MustCompile(`^([+-])?P(?:(\d+)W|(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?)$`)

// ParseISODuration reads an ISO 8601 duration of weeks, days, hours, minutes and seconds, with an
// optional sign. Years and months have no fixed length, so they are refused.
func ParseISODuration(s string) (time.Duration, error) {
	m := isoDurationRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("domain: %q is not an ISO 8601 period", s)
	}
	units := []time.Duration{7 * 24 * time.Hour, 24 * time.Hour, time.Hour, time.Minute, time.Second}
	var total time.Duration
	var seen bool
	for i, unit := range units {
		if m[i+2] == "" {
			continue
		}
		seen = true
		n, err := strconv.ParseInt(m[i+2], 10, 64)
		if err != nil || n > int64(math.MaxInt64/unit) || total > math.MaxInt64-time.Duration(n)*unit {
			return 0, fmt.Errorf("domain: ISO 8601 period %q is too long", s)
		}
		total += time.Duration(n) * unit
	}
	if !seen {
		return 0, fmt.Errorf("domain: ISO 8601 period %q has no length", s)
	}
	if m[1] == "-" {
		return -total, nil
	}
	return total, nil
}

// ResolveScheduleDate reads a compiled due or follow-up date (execution LLD §3.4). An RFC 3339
// date is fixed. A signed ISO 8601 duration is relative to the instance's base date, and without
// a base date it has no date yet.
func ResolveScheduleDate(raw string, base *time.Time) (at *time.Time, relative bool, err error) {
	if raw == "" {
		return nil, false, nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return &t, false, nil
	}
	d, err := ParseISODuration(raw)
	if err != nil {
		return nil, false, fmt.Errorf("domain: %q is neither an RFC 3339 date-time nor a signed ISO 8601 duration", raw)
	}
	if base == nil {
		return nil, true, nil
	}
	t := base.Add(d)
	return &t, true, nil
}

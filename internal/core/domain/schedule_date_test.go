package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveScheduleDate(t *testing.T) {
	base := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	cases := []struct {
		name         string
		raw          string
		base         *time.Time
		want         *time.Time
		wantRelative bool
		wantZone     int
	}{
		{name: "empty is no date", raw: "", base: &base},
		{name: "an RFC 3339 date is fixed", raw: "2026-12-01T10:00:00Z", base: &base, want: new(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))},
		{name: "a fixed date keeps its offset", raw: "2026-12-01T10:00:00+02:00", base: &base, want: new(time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)), wantZone: 7200},
		{name: "a fixed date needs no base", raw: "2026-12-01T10:00:00Z", want: new(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))},
		{name: "a negative duration is before the base", raw: "-P5D", base: &base, want: new(base.Add(-5 * 24 * time.Hour)), wantRelative: true},
		{name: "an unsigned duration is after the base", raw: "PT4H", base: &base, want: new(base.Add(4 * time.Hour)), wantRelative: true},
		{name: "a plus sign is after the base", raw: "+P1W", base: &base, want: new(base.Add(7 * 24 * time.Hour)), wantRelative: true},
		{name: "days and hours combine", raw: "-P1DT12H", base: &base, want: new(base.Add(-36 * time.Hour)), wantRelative: true},
		{name: "zero is the base itself", raw: "P0D", base: &base, want: &base, wantRelative: true},
		{name: "a relative date without a base has no date", raw: "-P5D", wantRelative: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, relative, err := ResolveScheduleDate(tc.raw, tc.base)

			require.NoError(t, err)
			assert.Equal(t, tc.wantRelative, relative)
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.True(t, got.Equal(*tc.want), "got %s, want %s", got, tc.want)
			_, offset := got.Zone()
			assert.Equal(t, tc.wantZone, offset)
		})
	}
}

func TestResolveScheduleDate_RefusesWhatIsNeitherForm(t *testing.T) {
	base := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	for _, raw := range []string{"tomorrow", "2026-12-01", "-5D", "P", "--P1D", "P1Y", "P1M", "pt5m", "-"} {
		t.Run(raw, func(t *testing.T) {
			_, _, err := ResolveScheduleDate(raw, &base)

			assert.Error(t, err)
		})
	}
}

func TestParseISODuration(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"PT30S", 30 * time.Second},
		{"PT5M", 5 * time.Minute},
		{"P2W", 14 * 24 * time.Hour},
		{"P1DT2H", 26 * time.Hour},
		{"-P1D", -24 * time.Hour},
		{"+PT1H", time.Hour},
		{"P0D", 0},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := ParseISODuration(tc.in)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParseISODuration_Errors(t *testing.T) {
	cases := []struct{ in, message string }{
		{"P", "has no length"},
		{"P1Y", "is not an ISO 8601 period"},
		{"P9999999999999999999D", "is too long"},
		{"-P9999999999999999999D", "is too long"},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			_, err := ParseISODuration(tc.in)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.message)
		})
	}
}

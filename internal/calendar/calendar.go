// Package calendar validates and evaluates schedule calendar values.
package calendar

import (
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/robfig/cron/v3"
)

// Next returns the first scheduled instant strictly after after, in UTC.
func Next(cronExpr, timezone string, after time.Time) (time.Time, error) {
	if strings.HasPrefix(cronExpr, "TZ=") || strings.HasPrefix(cronExpr, "CRON_TZ=") || len(strings.Fields(cronExpr)) != 5 {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "cron expression must contain exactly five fields without an embedded timezone")
	}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	schedule, err := parser.Parse(cronExpr)
	if err != nil {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "invalid cron expression: %v", err)
	}
	if timezone == "" || timezone == "Local" || strings.HasPrefix(timezone, "+") || strings.HasPrefix(timezone, "-") {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "timezone must be an IANA timezone")
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "invalid IANA timezone %q", timezone)
	}
	if timezone != "UTC" && loc.String() != timezone {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "timezone must be an IANA timezone")
	}
	// A five-field robfig schedule uses the location of its input time.
	next := schedule.Next(after.In(loc))
	if next.IsZero() {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "cron expression has no upcoming occurrence")
	}
	return next.UTC(), nil
}

// Instant parses an RFC3339 instant with an explicit zone and millisecond precision.
func Instant(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "invalid RFC3339 instant: %v", err)
	}
	if parsed.Nanosecond()%int(time.Millisecond) != 0 {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "instant must have millisecond precision")
	}
	if parsed.Year() < 0 || parsed.Year() > 9999 {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "instant is outside RFC3339 range")
	}
	utc := parsed.UTC()
	if utc.Year() < 0 || utc.Year() > 9999 {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "instant is outside RFC3339 range")
	}
	return utc, nil
}

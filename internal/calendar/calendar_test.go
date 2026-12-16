package calendar

import (
	"testing"
	"time"
)

func TestNext(t *testing.T) {
	after := time.Date(2026, time.March, 7, 15, 0, 0, 0, time.UTC)
	got, err := Next("30 9 * * *", "America/New_York", after)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, time.March, 8, 13, 30, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next() = %s, want %s", got, want)
	}
}

func TestNextRejectsInvalidInputs(t *testing.T) {
	for _, tc := range []struct{ expr, zone string }{
		{"@daily", "UTC"}, {"TZ=UTC 0 0 * * *", "UTC"}, {"0 0 30 2 *", "UTC"},
		{"0 0 * * *", ""}, {"0 0 * * *", "Local"}, {"0 0 * * *", "+02:00"}, {"0 0 * * *", "Not/AZone"},
	} {
		if _, err := Next(tc.expr, tc.zone, time.Now()); err == nil {
			t.Errorf("Next(%q, %q) succeeded; want error", tc.expr, tc.zone)
		}
	}
}

func TestInstant(t *testing.T) {
	got, err := Instant("2026-03-08T09:10:11.123-05:00")
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, time.March, 8, 14, 10, 11, 123000000, time.UTC)
	if !got.Equal(want) || got.Location() != time.UTC {
		t.Fatalf("Instant() = %s (%s), want %s UTC", got, got.Location(), want)
	}
}

func TestInstantRejectsInvalidInputs(t *testing.T) {
	for _, value := range []string{
		"2026-03-08T09:10:11", "2026-03-08", "2026-03-08T09:10:11.0001Z",
		"10000-03-08T09:10:11Z", "2026-02-30T09:10:11Z", "2026-03-08T09:10:11Zjunk",
	} {
		if _, err := Instant(value); err == nil {
			t.Errorf("Instant(%q) succeeded; want error", value)
		}
	}
}

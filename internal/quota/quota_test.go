package quota

import (
	"strings"
	"testing"
)

func TestParseOMPDropsIdentifiers(t *testing.T) {
	in := `{"reports":[{"provider":"openai-codex","limits":[{"label":"Claude 7 Day (Fable)","scope":{"windowId":"7d"},"window":{"durationMs":604800000,"resetsAt":1797663636000},
	"amount":{"used":4,"limit":100,"usedFraction":0.04,"unit":"percent"},"status":"ok"}],
	"metadata":{"planType":"prolite","limitReached":false,"orgId":"ORG-SECRET","email":"me@example.com"}}],
	"disabledCredentials":[{"provider":"anthropic","cause":"oauth refresh failed: OAuthError: url=https://x; body={\"error\":\"invalid_grant\"}","orgId":"ORG2"},
	{"provider":"mcp_oauth:profile:default:http://x/mcp","cause":"x"}]}`
	r, err := parseOMP([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(r) != 2 {
		t.Fatalf("reports = %+v", r)
	}
	l := r[0].Limits[0]
	if r[0].Provider != "openai-codex" || r[0].Plan != "prolite" || l.Window != "7d" || l.Label != "Claude 7 Day (Fable)" || l.UsedPercent != 4 || l.ResetsAt == nil || l.ResetsAt.Unix() != 1797663636 {
		t.Fatalf("report = %+v limit %+v", r[0], l)
	}
	if r[1].Provider != "anthropic" || r[1].Error != "credential disabled: oauth refresh failed" {
		t.Fatalf("disabled = %+v", r[1])
	}
	all := ""
	for _, x := range r {
		all += x.Provider + x.Plan + x.Error
	}
	for _, secret := range []string{"ORG", "example.com", "invalid_grant", "https://"} {
		if strings.Contains(all, secret) {
			t.Fatalf("leaked %q", secret)
		}
	}
}

func TestParseCodex(t *testing.T) {
	in := `{"rateLimits":{"limitId":"codex"},"rateLimitsByLimitId":{"codex":{"limitId":"codex","primary":{"usedPercent":4,"windowDurationMins":10080,"resetsAt":1797663636},
	"secondary":{"usedPercent":12.5,"windowDurationMins":300,"resetsAt":1797000000},"planType":"prolite","rateLimitReachedType":null}}}`
	r, err := parseCodex([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(r) != 1 || r[0].Plan != "prolite" || r[0].LimitReached || len(r[0].Limits) != 2 {
		t.Fatalf("reports = %+v", r)
	}
	if l := r[0].Limits; l[0].Window != "7d" || l[0].UsedPercent != 4 || l[1].Window != "5h" || l[1].UsedPercent != 12.5 {
		t.Fatalf("limits = %+v", l)
	}
}

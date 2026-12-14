package protocol

import "testing"

func TestValidateResume(t *testing.T) {
	for _, tc := range []struct {
		agent AgentType
		id    string
		ok    bool
	}{
		{AgentOpenCode, "", true},
		{AgentOpenCode, "ses_d8be7f37fffequusAqKDCqizln", true},
		{AgentOpenCode, "ses_01a27436-fd34-7b38-a0a9-ba80aa5bfdba", false}, // an agentmgr session_id
		{AgentOpenCode, "ses_d8be7f37fffequusAqKDCqizl", false},            // truncated
		{AgentOpenCode, "ses_D8BE7F37FFFEquusAqKDCqizln", false},           // the time part is lowercase hex
		{AgentOpenCode, "d8be7f37fffequusAqKDCqizln", false},
		{AgentClaude, "0f9e3c1a-2b4d-4e5f-8a6b-7c8d9e0f1a2b", true},
		{AgentClaude, "ses_d8be7f37fffequusAqKDCqizln", false},
		{AgentHermes, "x", false},
	} {
		if err := ValidateResume(tc.agent, tc.id); (err == nil) != tc.ok {
			t.Errorf("%s %q: %v", tc.agent, tc.id, err)
		}
	}
}

package main

import (
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/supervisor"
)

// interactiveCLIs are the agents' official interactive commands that
// continue one native session (by its full ID) in the current directory,
// for manual takeover. Each was checked worker → CLI → worker with the
// real CLI (see README, "Manual takeover").
func interactiveCLIs(cfg config.Config) map[protocol.AgentType]supervisor.Interactive {
	return map[protocol.AgentType]supervisor.Interactive{
		protocol.AgentClaude: func(id string) (string, []string) { return cfg.ClaudeBinary, []string{"--resume", id} },
		// Appends to the same thread (rollout); skip the update prompt.
		protocol.AgentCodex: func(id string) (string, []string) {
			return cfg.CodexBinary, []string{"resume", id, "-c", "check_for_update_on_startup=false"}
		},
		// A full UUID, never a prefix: OMP resolves prefixes and pickers.
		protocol.AgentOMP: func(id string) (string, []string) { return cfg.OMPBinary, []string{"--resume", id} },
		// --standalone: the TUI's own server exits with it; the default mode
		// would leave a shared background service writing the same database.
		protocol.AgentOpenCode: func(id string) (string, []string) {
			return cfg.OpenCodeBinary, []string{"--standalone", "-s", id}
		},
		protocol.AgentCline:  func(id string) (string, []string) { return cfg.ClineBinary, []string{"--id", id} },
		protocol.AgentHermes: func(id string) (string, []string) { return cfg.HermesBinary, []string{"--resume", id} },
	}
}

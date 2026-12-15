package main

import (
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/supervisor"
)

// interactiveCLIs are the agents' official interactive commands that
// continue a native session in the current directory, for manual takeover.
// An agent is listed only once its worker → CLI → worker round trip has
// been verified with the real CLI.
func interactiveCLIs(cfg config.Config) map[protocol.AgentType]supervisor.Interactive {
	return map[protocol.AgentType]supervisor.Interactive{
		protocol.AgentClaude: func(id string) (string, []string) { return cfg.ClaudeBinary, []string{"--resume", id} },
	}
}

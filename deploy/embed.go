// Package deploy embeds the systemd user units so the agentmgr binary can
// install itself on remote hosts.
package deploy

import _ "embed"

// SupervisorUnit is the systemd user unit of a standalone host supervisor.
//
//go:embed systemd/agentmgr-supervisor.service
var SupervisorUnit string

// SupervisorUnitName is the unit's file name.
const SupervisorUnitName = "agentmgr-supervisor.service"

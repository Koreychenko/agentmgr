// Package receiver embeds the OMP receiver extension so that `agentmgr omp`
// can load it into a session without installing anything into ~/.omp.
package receiver

import _ "embed"

// Source is the extension's TypeScript source.
//
//go:embed agentmgr-receiver.ts
var Source []byte

// FileName is the name the extension is written under.
const FileName = "agentmgr-receiver.ts"

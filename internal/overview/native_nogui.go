//go:build !gui

package overview

import (
	"context"
	"errors"
)

// ErrNoPanel is returned by RunNative in builds without the panel.
var ErrNoPanel = errors.New("this agentmgr was built without the native panel (default headless build); build it with `make build-gui` or `go build -tags gui`, or use the web overview")

// RunNative is unavailable without the gui build tag. The default build
// stays static and headless.
func RunNative(context.Context, Source) error { return ErrNoPanel }

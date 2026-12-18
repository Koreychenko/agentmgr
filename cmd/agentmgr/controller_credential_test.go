//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The receiver passes the scheduler capability on fd 3, so `agentmgr call`
// must prefer it over the environment and never need it in argv or env.
func TestControllerCredentialFromInheritedFD(t *testing.T) {
	if os.Getenv("AGENTMGR_CREDENTIAL_CHILD") == "1" {
		key, err := controllerCredential()
		if err != nil {
			fmt.Print("error: ", err)
			os.Exit(1)
		}
		fmt.Print(key)
		os.Exit(0)
	}
	key := strings.Repeat("ab", 32)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestControllerCredentialFromInheritedFD$")
	cmd.Env = append(os.Environ(), "AGENTMGR_CREDENTIAL_CHILD=1", "AGENTMGR_CONTROLLER_FD=3", "AGENTMGR_CONTROLLER=from-env")
	cmd.ExtraFiles = []*os.File{r}
	if _, err := w.WriteString(key + "\n"); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	out, err := cmd.Output()
	_ = r.Close()
	if err != nil || string(out) != key {
		t.Fatalf("credential from fd 3: %q (%v)", out, err)
	}
}

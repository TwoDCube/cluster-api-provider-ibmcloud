/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package managedtools

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/gomega"
)

// shellFunction returns the text of the bash function name in script, from its line "name(){" to the first line that
// is a closing brace, or nil when script has no such function.
//
// Parameters:
//   - script is the script's content.
//   - name is the function's name.
func shellFunction(script []byte, name string) []byte {
	start := bytes.Index(script, []byte("\n"+name+"(){\n"))
	if start < 0 {
		return nil
	}
	start++ // the function starts after the newline that ends the line before it
	end := bytes.Index(script[start:], []byte("\n}\n"))
	if end < 0 {
		return nil
	}
	return script[start : start+end+len("\n}\n")]
}

// TestCIRunsOnlyTheWholeManagedLanes checks validate_managed_flavor of hack/scripts/ci/ci-e2e.sh, which runs before the
// Boskos lease is taken: a managed CI job runs a whole lane, so it refuses E2E_MANAGED_LANE_PART, the local split mode,
// as well as a flavor that runs no lane. ci-e2e.sh itself runs its main function when sourced, so the test runs the
// function's own text, taken from the script, in bash with errexit as ci-e2e.sh does.
func TestCIRunsOnlyTheWholeManagedLanes(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatalf("the CI script tests need bash, which runs hack/scripts/ci/ci-e2e.sh in CI: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "hack", "scripts", "ci", "ci-e2e.sh"))
	if err != nil {
		t.Fatalf("reading ci-e2e.sh: %v", err)
	}
	function := shellFunction(raw, "validate_managed_flavor")
	if function == nil {
		t.Fatal("ci-e2e.sh has no function validate_managed_flavor(){ ... }")
	}
	testCases := []struct {
		name       string
		flavor     string
		part       string
		wantStatus int
		wantStderr string
	}{
		{name: "the IKS lane", flavor: "managed-iks"},
		{name: "the ROKS lane", flavor: "managed-roks-single-zone"},
		{name: "the CA rotation lane", flavor: "managed-iks-single-zone"},
		{name: "a part of the IKS lane", flavor: "managed-iks", part: "upgrade", wantStatus: 1,
			wantStderr: "managed e2e: E2E_MANAGED_LANE_PART=upgrade selects one part of the IKS lane, which only local " +
				"split runs use; ci-e2e.sh runs the whole lanes under a Boskos lease: unset E2E_MANAGED_LANE_PART"},
		{name: "a part with the ROKS lane", flavor: "managed-roks-single-zone", part: "core", wantStatus: 1,
			wantStderr: "E2E_MANAGED_LANE_PART=core selects one part of the IKS lane"},
		{name: "a flavor that runs no lane", flavor: "managed-roks", wantStatus: 1,
			wantStderr: "E2E_FLAVOR=managed-roks runs no managed lane"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			script := "set -o errexit -o nounset -o pipefail\n" + string(function) + "validate_managed_flavor\n"
			// bash comes from PATH, the script is the function's text from the repository plus the call.
			cmd := exec.CommandContext(ctx, bash, "-c", script) //nolint:gosec // G204: see above
			cmd.Env = append(os.Environ(), "E2E_FLAVOR="+tc.flavor, "E2E_MANAGED_LANE_PART="+tc.part)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err := cmd.Run()
			var exitErr *exec.ExitError
			if err != nil && !errors.As(err, &exitErr) {
				t.Fatalf("running validate_managed_flavor: %v (stderr: %s)", err, stderr.String())
			}
			g.Expect(cmd.ProcessState.ExitCode()).To(Equal(tc.wantStatus), "stderr: %s", stderr.String())
			if tc.wantStderr == "" {
				g.Expect(stderr.String()).To(BeEmpty())
				return
			}
			g.Expect(stderr.String()).To(ContainSubstring(tc.wantStderr))
		})
	}
}

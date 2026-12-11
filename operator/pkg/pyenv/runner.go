// SPDX-License-Identifier: Apache-2.0

package pyenv

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// RunnerPackages are what a function's runner needs on a machine's own
// Python of minor python ("3.13"): the VM's toolchain flags, a container's
// toolchain and the folder an agent prepares for a container job all carry
// them. The SDK's runner_packages (remote/call.py) asks the same: a call's
// records pack with zstd, Python's own from 3.14 and backports.zstd before.
// One the machine lacks starts every call twice, the second time in a venv
// of the runner's own (0.2 s a call).
func RunnerPackages(python string) []string {
	packages := []string{"cloudpickle", "boto3"}
	if minor, _ := strconv.Atoi(strings.TrimPrefix(python, "3.")); minor < 14 {
		packages = append(packages, "backports.zstd")
	}
	return packages
}

// pythonMinor is a Python 3 minor as a call's spec names it.
var pythonMinor = regexp.MustCompile(`^3\.[0-9]{1,2}$`)

// RunnerSiteArgs are uv's arguments that install RunnerPackages(python)
// into target, for a Python of that minor on arch, with no Python on the
// machine: glibc's wheels (manylinux 2.17, which python:3.x-slim and most
// images run) and never a source build, which would need one. python comes
// from a job's spec: anything but a minor is refused.
func RunnerSiteArgs(python, arch, target string) ([]string, error) {
	if !pythonMinor.MatchString(python) {
		return nil, fmt.Errorf("runner site: %q is no Python minor", python)
	}
	machine, ok := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[arch]
	if !ok {
		return nil, fmt.Errorf("runner site: no wheels for %s", arch)
	}
	args := []string{"pip", "install", "--quiet", "--no-cache", "--target", target,
		"--python-version", python, "--python-platform", machine + "-manylinux_2_17", "--only-binary", ":all:"}
	return append(args, RunnerPackages(python)...), nil
}

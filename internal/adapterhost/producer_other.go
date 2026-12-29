//go:build !darwin && !linux

package adapterhost

import "os/exec"

func producerCommand(path string) *exec.Cmd { return exec.Command(path) }
func terminateProducerGroup(*exec.Cmd)      {}

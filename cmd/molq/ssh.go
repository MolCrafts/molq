package main

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"strconv"

	"github.com/MolCrafts/molq/protocol"
)

// sshCommand is the system OpenSSH client; molq never implements SSH itself.
var sshCommand = "ssh"

const jobSSHUsage = "usage: molq job ssh --ref JSON [-- COMMAND...]"

// runJobSSH resolves a running allocation to its SSH destination over RPC and
// runs system ssh in this terminal. Serve holds no session: once ssh starts,
// the RPC connection is closed and ssh's exit status becomes molq's.
func runJobSSH(wire *caller, flags map[string][]string, rest []string) error {
	remote := []string{}
	if len(rest) > 0 {
		if rest[0] != "--" {
			return protocol.Fail("INVALID_INPUT", jobSSHUsage, nil)
		}
		remote = rest[1:]
	}
	ref, err := readJSON(required(flags, "--ref"))
	if err != nil {
		return err
	}
	result, err := wire.Call("jobs.connect", map[string]any{"ref": ref})
	if err != nil {
		return err
	}
	connection, _ := result.(map[string]any)["connection"].(map[string]any)
	argv, err := sshArgv(connection, remote)
	if err != nil {
		return err
	}
	_ = wire.Close()
	return runInteractive(argv)
}

// sshArgv maps a protocol Connection to OpenSSH options. "--" ends option
// parsing before the destination; the contract also rejects leading "-".
func sshArgv(connection map[string]any, remote []string) ([]string, error) {
	host, _ := connection["host"].(string)
	if host == "" || host[0] == '-' {
		return nil, protocol.Fail("INVALID_INPUT", "Connection has no usable host", map[string]any{"connection": connection})
	}
	argv := []string{sshCommand}
	if user, _ := connection["user"].(string); user != "" {
		argv = append(argv, "-l", user)
	}
	switch port := connection["port"].(type) {
	case float64:
		argv = append(argv, "-p", strconv.Itoa(int(port)))
	case int:
		argv = append(argv, "-p", strconv.Itoa(port))
	}
	if jump, _ := connection["proxy_jump"].(string); jump != "" {
		argv = append(argv, "-J", jump)
	}
	argv = append(argv, "--", host)
	return append(argv, remote...), nil
}

// runInteractive gives the terminal to argv. Interrupts go to the child (same
// process group); molq only waits for its exit status.
func runInteractive(argv []string) error {
	path, err := exec.LookPath(argv[0])
	if err != nil {
		return protocol.Fail("RUNTIME_UNAVAILABLE", "System ssh is not installed or not on PATH", map[string]any{"command": argv[0]})
	}
	command := exec.Command(path, argv[1:]...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	err = command.Run()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &exit):
		return commandExit{exit.ExitCode()}
	default:
		return protocol.Fail("RUNTIME_UNAVAILABLE", "Cannot run system ssh", map[string]any{"command": path, "detail": err.Error()})
	}
}

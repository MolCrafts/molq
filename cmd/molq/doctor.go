package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/MolCrafts/molq/client"
	"github.com/MolCrafts/molq/config"
	"github.com/MolCrafts/molq/protocol"
)

// runPing asks the selected serve process for molq.hello and reports only whether it answered.
func runPing(args []string) error {
	probe, err := newProbe(args, "ping")
	if err != nil {
		return err
	}
	defer probe.close()
	if probe.helloErr != nil {
		return probe.helloErr
	}
	return printJSON(map[string]any{"ok": true})
}

// runHealth reports whether the selected installation is ready. It does not explain failures.
func runHealth(args []string) error {
	return runChecks(args, "health", false)
}

// runDoctor reports each check with its path and, on failure, the error.
func runDoctor(args []string) error {
	return runChecks(args, "doctor", true)
}

func runChecks(args []string, command string, diagnose bool) error {
	probe, err := newProbe(args, command)
	if err != nil {
		return err
	}
	defer probe.close()
	checks := []map[string]any{}
	if probe.registryPath != "" {
		registryCheck := map[string]any{"name": "registry", "ok": probe.registryErr == nil}
		if diagnose {
			registryCheck["path"] = probe.registryPath
			attachError(registryCheck, probe.registryErr)
		}
		checks = append(checks, registryCheck)
	}
	if probe.configChecked {
		configCheck := map[string]any{"name": "config", "ok": probe.configErr == nil}
		if diagnose {
			configCheck["path"] = probe.configPath
			attachError(configCheck, probe.configErr)
		}
		checks = append(checks, configCheck)
	}
	helloCheck := map[string]any{"name": "hello", "ok": probe.helloErr == nil}
	if diagnose {
		attachError(helloCheck, probe.helloErr)
	}
	checks = append(checks, helloCheck)
	ok := true
	for _, check := range checks {
		if check["ok"] != true {
			ok = false
		}
	}
	if err := printJSON(map[string]any{"ok": ok, "checks": checks}); err != nil {
		return err
	}
	if !ok {
		probe.close()
		return commandExit{1}
	}
	return nil
}

type probe struct {
	wire          *client.Wire
	helloErr      error
	endpoint      string
	registryPath  string
	configPath    string
	configChecked bool
	registryErr   error
	configErr     error
}

func newProbe(args []string, command string) (*probe, error) {
	flags, positionals, err := parseOptions(command, args)
	if err != nil {
		return nil, err
	}
	if len(positionals) > 0 {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq "+command, nil)
	}
	explicit := first(flags["--config"])
	item := &probe{configPath: orString(explicit, config.DefaultPath())}
	options, _, err := connect(flags)
	if _, missing := os.Stat(item.configPath); missing == nil || explicit != "" || err != nil {
		item.configChecked = true
	}
	if err != nil { // No command works before this is mended, so nothing else is asked.
		item.configErr, item.helloErr = err, err
		return item, nil
	}
	item.endpoint = options.Endpoint
	if item.endpoint == "" {
		item.registryPath = orString(options.Registry, filepath.Join(filepath.Dir(config.DefaultPath()), "registry.db"))
	}
	item.wire = client.New(options)
	_, item.helloErr = item.wire.Call("molq.hello", map[string]any{})
	if item.endpoint == "" {
		item.registryErr = item.helloErr
	}
	return item, nil
}

func (p *probe) close() {
	if p.wire != nil {
		_ = p.wire.Close()
		p.wire = nil
	}
}

func attachError(check map[string]any, err error) {
	if err == nil {
		return
	}
	item, ok := err.(*protocol.Error)
	if !ok {
		item = protocol.Fail("INTERNAL_ERROR", err.Error(), nil)
	}
	check["error"] = item.Data()
}

func printJSON(value any) error {
	encoded, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "result": value})
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stdout, string(encoded))
	return nil
}

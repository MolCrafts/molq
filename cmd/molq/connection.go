package main

import (
	"os"

	"github.com/MolCrafts/molq/client"
	"github.com/MolCrafts/molq/config"
)

type caller = client.Wire

var clientExecutable = os.Executable

// connect says which serve process a command talks to. An option goes before the
// configuration file, and that before the default.
func connect(flags map[string][]string) (client.Options, config.File, error) {
	explicit := first(flags["--config"])
	file, _, err := config.Open(explicit)
	if err != nil {
		return client.Options{}, config.File{}, err
	}
	executable := file.Client.Executable
	if executable == "" {
		if executable, err = clientExecutable(); err != nil {
			return client.Options{}, config.File{}, err
		}
	}
	return client.Options{
		Endpoint: orString(first(flags["--endpoint"]), file.Client.Endpoint),
		Token:    orString(first(flags["--token"]), file.Client.Token),
		Registry: orString(first(flags["--registry"]), file.Client.Registry),
		Config:   explicit, Executable: executable,
	}, file, nil
}

func newCaller(flags map[string][]string) (*caller, error) {
	options, _, err := connect(flags)
	if err != nil {
		return nil, err
	}
	return client.New(options), nil
}

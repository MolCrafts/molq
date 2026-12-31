// Package config reads the molq configuration file. It does not read MOLQ_* variables.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/MolCrafts/molq/protocol"
	"gopkg.in/yaml.v3"
)

// File is what a process needs before it can ask serve anything. Everything
// else is kept in the registry.
type File struct {
	Serve struct {
		Host  string `json:"host" yaml:"host"`
		Port  int    `json:"port" yaml:"port"`
		Token string `json:"token" yaml:"token"`
	} `json:"serve" yaml:"serve"`
	Client struct {
		Endpoint   string `json:"endpoint" yaml:"endpoint"`
		Token      string `json:"token" yaml:"token"`
		Registry   string `json:"registry" yaml:"registry"`
		Executable string `json:"executable" yaml:"executable"`
		Watch      struct {
			Interval      float64  `json:"interval" yaml:"interval"`
			Clusters      []string `json:"clusters" yaml:"clusters"`
			NerveEndpoint string   `json:"nerve_endpoint" yaml:"nerve_endpoint"`
		} `json:"watch" yaml:"watch"`
	} `json:"client" yaml:"client"`
	Settings any `json:"settings" yaml:"settings"`
	Presets  any `json:"presets" yaml:"presets"`
	Projects any `json:"projects" yaml:"projects"`
}

// DefaultPath is the configuration file used when --config is omitted.
// It lives next to the registry.
func DefaultPath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		home = "."
	}
	return filepath.Join(home, ".molcrafts", "molq", "config.json")
}

// Open reads the file that --config names, or the default file when it names
// none. Only the default file may be missing: whoever names a file wants what is
// in it, and must not get the default registry instead.
func Open(explicit string) (File, string, error) {
	path := explicit
	if path == "" {
		path = DefaultPath()
	}
	body, err := os.ReadFile(path)
	if explicit == "" && errors.Is(err, fs.ErrNotExist) {
		return File{}, path, nil
	}
	if err != nil {
		return File{}, path, unreadable(path, err)
	}
	file, err := parse(path, body)
	return file, path, err
}

func unreadable(path string, cause error) error {
	return protocol.Fail("INVALID_INPUT", "Cannot read configuration file", map[string]any{"path": path, "detail": cause.Error()})
}

func parse(path string, body []byte) (File, error) {
	var err error
	var file File
	// A field that molq does not have is a mistake that would be silent otherwise.
	if strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".yml") {
		decoder := yaml.NewDecoder(bytes.NewReader(body))
		decoder.KnownFields(true)
		if err = decoder.Decode(&file); err == io.EOF {
			err = nil // An empty document.
		}
	} else {
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err = decoder.Decode(&file); err == nil {
			if _, end := decoder.Token(); end != io.EOF {
				err = errors.New("more than one JSON document")
			}
		}
	}
	if err != nil {
		return File{}, unreadable(path, err)
	}
	if file.Settings != nil || file.Presets != nil || file.Projects != nil {
		return File{}, protocol.Fail("INVALID_INPUT",
			"settings, presets and projects are kept in the registry; set them with config.set, presets.set and projects.set, then remove them from this file",
			map[string]any{"path": path})
	}
	file.Client.Executable = atHome(file.Client.Executable)
	file.Client.Registry = atHome(file.Client.Registry)
	return file, nil
}

// atHome reads the "~/" that a shell would expand on a command line.
func atHome(path string) string {
	rest, found := strings.CutPrefix(path, "~/")
	home, err := os.UserHomeDir()
	if !found || err != nil {
		return path
	}
	return filepath.Join(home, rest)
}

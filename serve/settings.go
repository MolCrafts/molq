package serve

import (
	"path"
	"slices"
	"strings"

	"github.com/MolCrafts/molq/protocol"
)

// The kinds of settings in the registry. A project's defaults have the key
// "<Cluster ID>:<path>".
const (
	runtimeSettings = "settings"
	presetSettings  = "presets"
	projectSettings = "projects"
)

const defaultCacheEntries = 4096

var runtimeKeys = []string{"default_cluster", "cache_max_age", "cache_max_entries", "gpu_budget", "cpu_budget"}

// validSetting reports whether a runtime setting exists and takes this value.
func validSetting(key string, value any) bool {
	number, isNumber := value.(float64)
	switch key {
	case "default_cluster":
		_, ok := value.(string)
		return ok
	case "cache_max_entries", "gpu_budget", "cpu_budget":
		whole, ok := protocol.Int(value)
		return ok && whole > 0 && whole <= 1000000
	case "cache_max_age":
		if whole, ok := protocol.Int(value); ok {
			number, isNumber = float64(whole), true
		}
		return isNumber && number > 0 && number <= 1000000
	}
	return false
}

// runtime reads the settings of serve itself. When the registry does not
// answer, the last known ones stay in force.
func (s *Service) runtime() map[string]any {
	items, err := s.Registry.Settings(runtimeSettings)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		s.settings = map[string]any{}
		for _, item := range items {
			s.settings[item.Key] = item.Value
		}
	}
	return s.settings
}

func (s *Service) budget() budgets {
	settings := s.runtime()
	gpus, _ := protocol.Int(settings["gpu_budget"])
	cpus, _ := protocol.Int(settings["cpu_budget"])
	return budgets{gpus: gpus, cpus: cpus}
}

// setting returns one stored value, or nil.
func (s *Service) setting(kind, key string) (any, error) {
	items, err := s.Registry.Settings(kind)
	for _, item := range items {
		if item.Key == key {
			return item.Value, nil
		}
	}
	return nil, err
}

func (s *Service) configure(method string, params map[string]any) (any, error) {
	key, value := stringField(params["key"]), params["value"]
	kind := presetSettings
	switch method {
	case "config.get":
		if !slices.Contains(runtimeKeys, key) {
			return nil, protocol.Fail("INVALID_INPUT", "Unknown runtime setting", map[string]any{"key": key})
		}
		kind = runtimeSettings
		fallthrough
	case "presets.get":
		value, err := s.setting(kind, key)
		if err != nil {
			return nil, err
		}
		return map[string]any{"key": key, "value": value}, nil
	case "presets.list":
		items, err := s.Registry.Settings(kind)
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			out = append(out, map[string]any{"key": item.Key, "value": item.Value})
		}
		return out, err
	case "config.set":
		if value == nil && slices.Contains(runtimeKeys, key) {
			if _, err := s.Registry.RemoveSetting(runtimeSettings, key); err != nil {
				return nil, err
			}
			s.applySettings()
			s.Notify()
			return map[string]any{"key": key, "value": nil}, nil
		}
		if !validSetting(key, value) {
			return nil, protocol.Fail("INVALID_INPUT", "Unknown or invalid runtime setting", map[string]any{"key": key})
		}
		kind = runtimeSettings
	case "presets.set":
		var err error
		if value, err = s.presetValue(mapValue(value)); err != nil {
			return nil, err
		}
	case "presets.remove":
		removed, err := s.Registry.RemoveSetting(kind, key)
		s.Notify()
		return map[string]any{"key": key, "removed": removed}, err
	case "projects.list":
		return s.listProjects(stringField(params["cluster"]))
	default:
		return s.configureProject(method, params)
	}
	if err := s.Registry.SetSetting(kind, key, value); err != nil {
		return nil, err
	}
	if kind == runtimeSettings {
		s.applySettings()
		s.obs.Clear()
	}
	s.Notify()
	return map[string]any{"key": key, "value": value}, nil
}

func (s *Service) applySettings() {
	entries, ok := protocol.Int(s.runtime()["cache_max_entries"])
	if !ok {
		entries = defaultCacheEntries
	}
	s.obs.SetMaxEntries(entries)
}

// configureProject stores or removes the defaults of one project directory.
func (s *Service) configureProject(method string, params map[string]any) (any, error) {
	name, project := stringField(params["cluster"]), stringField(params["path"])
	id := name
	cluster, err := s.Registry.Get(name)
	if err == nil {
		id = stringField(cluster["id"])
	}
	if method == "projects.remove" {
		// Defaults can outlive their Cluster; the recorded ID still names them.
		if item, ok := err.(*protocol.Error); err != nil && !(ok && item.Kind == "CLUSTER_NOT_FOUND") {
			return nil, err
		}
		removed := false
		for _, owner := range []string{id, name} {
			if removed {
				break
			}
			if removed, err = s.Registry.RemoveSetting(projectSettings, owner+":"+project); err != nil {
				return nil, err
			}
			id = owner
		}
		s.Notify()
		return map[string]any{"cluster": id, "path": project, "removed": removed}, nil
	}
	if err != nil {
		return nil, err
	}
	if !path.IsAbs(project) || path.Clean(project) != project || project == "/" || strings.ContainsAny(project, "\r\n\x00") {
		return nil, protocol.Fail("INVALID_INPUT", "Project defaults require an absolute clean project path", map[string]any{"path": project})
	}
	binding := map[string]any{"defaults": params["defaults"]}
	if note, ok := params["note"]; ok {
		binding["note"] = note
	}
	if err := s.Registry.SetSetting(projectSettings, id+":"+project, binding); err != nil {
		return nil, err
	}
	s.Notify()
	binding["cluster"], binding["path"] = id, project
	return binding, nil
}

// listProjects returns project defaults with the Cluster name when it still exists.
func (s *Service) listProjects(name string) ([]map[string]any, error) {
	only := ""
	if name != "" {
		cluster, err := s.Registry.Get(name)
		if err != nil {
			return nil, err
		}
		only = stringField(cluster["id"])
	}
	items, err := s.Registry.Settings(projectSettings)
	if err != nil {
		return nil, err
	}
	out := []map[string]any{}
	for _, item := range items {
		id, project, _ := strings.Cut(item.Key, ":")
		if only != "" && id != only {
			continue
		}
		binding := mapValue(item.Value)
		binding["cluster"], binding["path"], binding["cluster_name"] = id, project, nil
		if cluster, err := s.Registry.Get(id); err == nil {
			binding["cluster_name"] = cluster["name"]
		}
		out = append(out, binding)
	}
	return out, nil
}

// projectDefaults returns the defaults of the nearest ancestor of root that has any.
func (s *Service) projectDefaults(cluster, root string) (string, map[string]any, error) {
	items, err := s.Registry.Settings(projectSettings)
	if err != nil || len(items) == 0 {
		return "", nil, err
	}
	known := map[string]any{}
	for _, item := range items {
		known[item.Key] = item.Value
	}
	for current := path.Clean(root); current != "/" && current != "."; current = path.Dir(current) {
		if value, ok := known[cluster+":"+current]; ok {
			return current, mapValue(mapValue(value)["defaults"]), nil
		}
	}
	return "", nil, nil
}

package serve

import "github.com/MolCrafts/molq/protocol"

func (s *Service) configure(method string, params map[string]any) (any, error) {
	if s.config == nil {
		return nil, protocol.Fail("INVALID_INPUT", "Configuration file is required", nil)
	}
	switch method {
	case "config.reload":
		if err := s.config.Reload(); err != nil {
			return nil, err
		}
		s.applySettings()
		s.Notify()
		return map[string]any{"reloaded": true}, nil
	case "presets.list":
		return s.config.List("presets")
	case "config.get":
		return s.config.Get("settings", stringField(params["key"]))
	case "presets.get":
		return s.config.Get("presets", stringField(params["key"]))
	case "config.set":
		result, err := s.config.Set("settings", stringField(params["key"]), params["value"])
		if err != nil {
			return nil, err
		}
		s.applySettings()
		s.Notify()
		return result, nil
	case "presets.set":
		value, err := s.presetValue(mapValue(params["value"]))
		if err != nil {
			return nil, err
		}
		result, err := s.config.Set("presets", stringField(params["key"]), value)
		if err != nil {
			return nil, err
		}
		s.Notify()
		return result, nil
	case "presets.remove":
		result, err := s.config.Remove("presets", stringField(params["key"]))
		if err == nil {
			s.Notify()
		}
		return result, err
	case "projects.list":
		return s.listProjects(stringField(params["cluster"]))
	case "projects.set", "projects.remove":
		key, name := stringField(params["cluster"]), stringField(params["path"])
		cluster, err := s.Registry.Get(key)
		if item, ok := err.(*protocol.Error); ok && item.Kind == "CLUSTER_NOT_FOUND" && method == "projects.remove" {
			// A binding can outlive its Cluster; remove it by the recorded ID.
			result, err := s.config.RemoveProject(key, name)
			if err == nil {
				s.Notify()
			}
			return result, err
		}
		if err != nil {
			return nil, err
		}
		id := stringField(cluster["id"])
		var result map[string]any
		if method == "projects.remove" {
			result, err = s.config.RemoveProject(id, name)
			if err == nil && result["removed"] != true && key != id {
				// The key may be the ID of a removed Cluster whose name was reused.
				result, err = s.config.RemoveProject(key, name)
			}
		} else {
			binding := map[string]any{"defaults": params["defaults"]}
			if note, ok := params["note"]; ok {
				binding["note"] = note
			}
			result, err = s.config.SetProject(id, name, binding)
		}
		if err == nil {
			s.Notify()
		}
		return result, err
	default:
		return nil, protocol.Fail("METHOD_NOT_FOUND", "Unknown RPC method", map[string]any{"method": method})
	}
}

func (s *Service) applySettings() {
	s.ensure()
	if s.config == nil {
		return
	}
	s.obs.SetMaxEntries(s.config.Entries(4096))
	s.obs.Clear()
}

// listProjects returns bindings with the Cluster name when it still exists.
func (s *Service) listProjects(name string) ([]map[string]any, error) {
	id := ""
	if name != "" {
		cluster, err := s.Registry.Get(name)
		if err != nil {
			return nil, err
		}
		id = stringField(cluster["id"])
	}
	bindings := s.config.Projects(id)
	for _, binding := range bindings {
		binding["cluster_name"] = nil
		if cluster, err := s.Registry.Get(stringField(binding["cluster"])); err == nil {
			binding["cluster_name"] = cluster["name"]
		}
	}
	return bindings, nil
}

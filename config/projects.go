package config

import (
	"path"
	"sort"
	"strings"

	"github.com/MolCrafts/molq/protocol"
)

// Project bindings live under projects.<cluster ID>.<absolute target path> as
// {"defaults": Defaults, "note": text}. They are user preferences for one
// destination, not Job state.

// ProjectPath reports whether name is an absolute, clean target project path.
func ProjectPath(name string) bool {
	return path.IsAbs(name) && path.Clean(name) == name && name != "/" && !strings.ContainsAny(name, "\r\n\x00")
}

// Projects returns bindings in cluster and path order. An empty cluster lists all.
func (s *Store) Projects(cluster string) []map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	section := s.section("projects")
	clusters := make([]string, 0, len(section))
	for id := range section {
		if cluster == "" || id == cluster {
			clusters = append(clusters, id)
		}
	}
	sort.Strings(clusters)
	out := []map[string]any{}
	for _, id := range clusters {
		bindings, _ := section[id].(map[string]any)
		paths := make([]string, 0, len(bindings))
		for name := range bindings {
			paths = append(paths, name)
		}
		sort.Strings(paths)
		for _, name := range paths {
			binding, _ := clone(bindings[name]).(map[string]any)
			binding["cluster"], binding["path"] = id, name
			out = append(out, binding)
		}
	}
	return out
}

// SetProject stores one binding and returns it.
func (s *Store) SetProject(cluster, name string, binding map[string]any) (map[string]any, error) {
	if cluster == "" || !ProjectPath(name) {
		return nil, protocol.Fail("INVALID_INPUT", "Project binding requires a Cluster and an absolute clean project path", nil)
	}
	if err := s.locked(func() error {
		data, err := s.read()
		if err != nil {
			return err
		}
		section := data["projects"].(map[string]any)
		bindings, _ := section[cluster].(map[string]any)
		if bindings == nil {
			bindings = map[string]any{}
		}
		bindings[name] = clone(binding)
		section[cluster] = bindings
		return s.save(data)
	}); err != nil {
		return nil, err
	}
	out, _ := clone(binding).(map[string]any)
	out["cluster"], out["path"] = cluster, name
	return out, nil
}

// RemoveProject deletes one binding and reports whether it existed.
func (s *Store) RemoveProject(cluster, name string) (map[string]any, error) {
	removed := false
	if err := s.locked(func() error {
		data, err := s.read()
		if err != nil {
			return err
		}
		section := data["projects"].(map[string]any)
		bindings, _ := section[cluster].(map[string]any)
		if _, removed = bindings[name]; !removed {
			return nil
		}
		delete(bindings, name)
		if len(bindings) == 0 {
			delete(section, cluster)
		}
		return s.save(data)
	}); err != nil {
		return nil, err
	}
	return map[string]any{"cluster": cluster, "path": name, "removed": removed}, nil
}

// ProjectDefaults returns the binding of the nearest ancestor of root, or nil.
func (s *Store) ProjectDefaults(cluster, root string) (string, map[string]any) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bindings, _ := s.section("projects")[cluster].(map[string]any)
	for current := path.Clean(root); current != "/" && current != "."; current = path.Dir(current) {
		if binding, ok := bindings[current].(map[string]any); ok {
			defaults, _ := clone(binding["defaults"]).(map[string]any)
			return current, defaults
		}
	}
	return "", nil
}

func validateProjects(section map[string]any) error {
	for cluster, value := range section {
		bindings, ok := value.(map[string]any)
		if cluster == "" || !ok {
			return protocol.Fail("INVALID_INPUT", "Project bindings must be grouped by Cluster ID", nil)
		}
		for name, binding := range bindings {
			if !ProjectPath(name) {
				return protocol.Fail("INVALID_INPUT", "Project binding path must be absolute and clean", map[string]any{"path": name})
			}
			if err := protocol.Current().ValidateDocument(binding, "#/$defs/ProjectBinding"); err != nil {
				return err
			}
		}
	}
	return nil
}

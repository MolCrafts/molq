package serve

import "github.com/MolCrafts/molq/protocol"

// presetOnlyFields describe a preset rather than the request it contributes.
var presetOnlyFields = []string{"note", "cluster"}

// layerDefaults folds Defaults fragments in order with the same rule Normalize
// applies to a spec: resources and scheduling merge per key, env merges per
// variable and cwd takes the last value.
func layerDefaults(layers ...map[string]any) map[string]any {
	out := map[string]any{}
	for _, layer := range layers {
		for _, section := range []string{"resources", "scheduling", "env"} {
			value, ok := layer[section]
			if !ok {
				continue
			}
			merged := cloneMap(mapValue(out[section]))
			for key, item := range mapValue(deepCopy(value)) {
				merged[key] = item
			}
			out[section] = merged
		}
		if cwd, ok := layer["cwd"]; ok {
			out["cwd"] = cwd
		}
	}
	return out
}

// defaultsFor returns the defaults one submission starts from: destination
// defaults, then the project binding nearest to the first root that has one,
// then presets in the order named. roots list the resolved project root before
// the path as requested, so a binding written through a symlink still applies.
// applied names the preferences that contributed.
func (s *Service) defaultsFor(cluster map[string]any, names []any, roots ...string) (map[string]any, map[string]any, error) {
	id := stringField(cluster["id"])
	layers := []map[string]any{mapValue(cluster["defaults"])}
	applied := map[string]any{"project": nil, "presets": []any{}}
	for _, root := range roots {
		if root == "" {
			continue
		}
		matched, defaults, err := s.projectDefaults(id, root)
		if err != nil {
			return nil, nil, err
		}
		if matched != "" {
			layers = append(layers, defaults)
			applied["project"] = matched
			break
		}
	}
	used := make([]any, 0, len(names))
	for _, raw := range names {
		name := stringField(raw)
		value, err := s.setting(presetSettings, name)
		if err != nil {
			return nil, nil, err
		}
		if value == nil {
			return nil, nil, protocol.Fail("INVALID_INPUT", "Unknown preset", map[string]any{"key": name})
		}
		preset := mapValue(value)
		if owner := stringField(preset["cluster"]); owner != "" && owner != id {
			return nil, nil, protocol.Fail("INVALID_INPUT", "Preset belongs to another Cluster", map[string]any{"key": name, "cluster": owner})
		}
		for _, field := range presetOnlyFields {
			delete(preset, field)
		}
		layers = append(layers, preset)
		used = append(used, name)
	}
	applied["presets"] = used
	return layerDefaults(layers...), applied, nil
}

// presetValue binds a preset's optional cluster to the stable Cluster ID.
func (s *Service) presetValue(value map[string]any) (map[string]any, error) {
	out := mapValue(deepCopy(value))
	name := stringField(out["cluster"])
	if name == "" {
		return out, nil
	}
	cluster, err := s.Registry.Get(name)
	if err != nil {
		return nil, err
	}
	out["cluster"] = cluster["id"]
	return out, nil
}

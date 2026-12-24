package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var pluginSchemas sync.Map

// SHA256 identifies this exact contract document. Before 1.0 the protocol has
// no independent version, so external Scheduler processes must match it.
func (c *Contract) SHA256() string {
	sum := sha256.Sum256(c.raw)
	return hex.EncodeToString(sum[:])
}

// ValidatePlugin checks one external Scheduler message. part is "params" or
// "result" of a scheduler.* method in the contract's scheduler_plugin section.
func (c *Contract) ValidatePlugin(method, part string, value any) error {
	if err := bounded(value, 0); err != nil {
		return err
	}
	pointer := "#/scheduler_plugin/methods/" + strings.ReplaceAll(method, "/", "~1") + "/" + part
	var compiled *jsonschema.Schema
	if cached, ok := pluginSchemas.Load(pointer); ok {
		compiled = cached.(*jsonschema.Schema)
	} else {
		item, err := c.pointer(pointer)
		if err != nil {
			return Fail("METHOD_NOT_FOUND", "Unknown external Scheduler method", map[string]any{"method": method})
		}
		pluginSchemas.Store(pointer, item)
		compiled = item
	}
	if err := compiled.Validate(value); err != nil {
		return Fail("INVALID_INPUT", "External Scheduler message does not match the contract", map[string]any{
			"method": method, "part": part, "reason": err.Error(),
		})
	}
	return nil
}

// PluginErrorKind reports whether an external Scheduler may report kind.
func (c *Contract) PluginErrorKind(kind string) bool {
	return c.pluginKinds[kind]
}

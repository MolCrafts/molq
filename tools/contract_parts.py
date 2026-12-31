"""Schema pieces that every part of the protocol contract uses."""


def obj(properties, required=()):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }


def ref(name):
    return {"$ref": f"#/$defs/{name}"}


string = {"type": "string", "minLength": 1, "maxLength": 4096}
identifier = {"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"}
positive = {"type": "integer", "minimum": 1, "maximum": 1000000}
file_path = {"type": "string", "maxLength": 4096}
# A program of the site: molq runs it without a shell and passes config on unread.
program = obj(
    {
        "command": {"type": "array", "items": string, "minItems": 1, "maxItems": 64},
        "config": {"type": "object"},
    },
    ["command"],
)

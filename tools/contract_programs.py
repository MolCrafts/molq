"""What programs of a site print: the answers molq reads from them."""

from contract_parts import file_path, obj, ref, string

# Where ssh reaches an open machine; no field may start with "-".
_ssh_word = {"type": "string", "maxLength": 1024, "pattern": "^[^-\\s][^\\s]*$"}
argument = {"type": "string", "maxLength": 131072}
arguments = {"type": "array", "items": argument, "minItems": 1, "maxItems": 4096}


def add_programs(defs):
    """Add the messages of lifecycle and scheduler programs to ``defs``."""
    defs["Connection"] = obj(
        {
            "host": _ssh_word,
            "user": {"type": "string", "pattern": "^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$"},
            "port": {"type": "integer", "minimum": 1, "maximum": 65535},
            "proxy_jump": _ssh_word,
            "identity_file": _ssh_word,
        },
        ["host"],
    )
    defs["Connection"]["description"] = (
        "SSH destination of an open machine: ssh [-l user] [-p port] "
        "[-J proxy_jump] [-i identity_file] host."
    )
    # What a lifecycle command prints: the answer to one call, or why it failed.
    defs["LifecycleReply"] = {
        "oneOf": [
            obj(
                {
                    "result": {
                        **obj(
                            {
                                "state": {"enum": ["opening", "open", "closed"]},
                                # A Connection, unless a transport program reads it.
                                "connection": {"type": "object"},
                                "reason": {"type": "string", "maxLength": 4096},
                            }
                        ),
                        "if": {
                            "required": ["state"],
                            "properties": {"state": {"const": "open"}},
                        },
                        "then": {"required": ["connection"]},
                    }
                },
                ["result"],
            ),
            obj({"error": ref("ErrorData")}, ["error"]),
        ]
    }
    # What an image program prints. An image is named by digest; a tag may say
    # where to pull it from.
    defs["ImageReply"] = {
        "oneOf": [
            obj(
                {
                    "result": obj(
                        {
                            "reference": {
                                "type": "string",
                                "maxLength": 512,
                                "pattern": "^[^\\s@]+/[^\\s@]+@sha256:[0-9a-f]{64}$",
                            },
                            "details": {"type": "object"},
                        }
                    )
                },
                ["result"],
            ),
            obj({"error": ref("ErrorData")}, ["error"]),
        ]
    }
    # What a scheduler program prints, one JSON object per line: commands it wants run
    # on the target, each answered with returncode, stdout and stderr, then the result.
    time = {"type": "string", "format": "date-time", "maxLength": 64}
    defs["SchedulerMessage"] = {
        "oneOf": [
            obj(
                {
                    "run": obj(
                        {"argv": arguments, "input": {"type": "string"}}, ["argv"]
                    )
                },
                ["run"],
            ),
            obj(
                {
                    "result": obj(
                        {"jobs": {"type": "array", "items": ref("ProgramJob")}}
                    )
                },
                ["result"],
            ),
            obj({"error": ref("ErrorData")}, ["error"]),
        ]
    }
    defs["ProgramJob"] = obj(
        {
            "native_id": defs["JobRef"]["properties"]["native_id"],
            "incarnation": string,
            "state": defs["JobSnapshot"]["properties"]["state"],
            "raw_state": string,
            "exit_code": {"type": "integer"},
            "failure_reason": string,
            "workdir": file_path,
            "submitted_at": time,
            "started_at": time,
            "ended_at": time,
        },
        ["native_id", "state"],
    )

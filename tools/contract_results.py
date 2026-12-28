"""What every method answers, and the kinds of error with their CLI exit codes."""

from contract_parts import file_path, identifier, obj, ref, string

# The one list of error kinds molq reports. A program of the site may answer with
# a kind of its own, for which the CLI exits with 1.
errors = {
    kind: code
    for code, kinds in {
        1: ["INTERNAL_ERROR"],
        2: ["INVALID_INPUT", "METHOD_NOT_FOUND"],
        3: ["CLUSTER_NOT_FOUND", "CACHE_MISS", "FILE_UNAVAILABLE"],
        4: [
            "RUNTIME_UNAVAILABLE",
            "SCHEDULER_UNAVAILABLE",
            "TRANSPORT_UNAVAILABLE",
            "CONNECTION_TIMEOUT",
            "IMAGE_BACKEND_UNAVAILABLE",
        ],
        5: [
            "SCHEDULER_UNSUPPORTED",
            "TRANSFER_UNSUPPORTED",
            "RESOURCE_REQUEST_INVALID",
            "EXECUTION_RESOURCE_CONFLICT",
            "RPC_CHANNEL_UNSUPPORTED",
            "STATE_SCHEMA_INCOMPATIBLE",
            "IMAGE_REFERENCE_INVALID",
            "IMAGE_RESOLVE_UNSUPPORTED",
        ],
        6: ["WAIT_TIMEOUT", "IMAGE_BUILD_TIMEOUT"],
        7: [
            "AUTH_REQUIRED",
            "PERMISSION_DENIED",
            "SUBMISSION_REJECTED",
            "CANCEL_REJECTED",
            "REQUEUE_REJECTED",
            "IMAGE_BUILD_REJECTED",
        ],
        8: ["PARTIAL_FAILURE"],
        9: ["IMAGE_BUILD_FAILED"],
        10: [
            "CONFLICT",
            "STATE_BUSY",
            "OUTCOME_UNKNOWN",
            "REGISTRY_MISMATCH",
            "JOB_IDENTITY_MISMATCH",
            "JOB_IDENTITY_UNVERIFIABLE",
            "IMAGE_BASE_CHANGED",
            "IMAGE_DIGEST_UNVERIFIED",
            "IMAGE_TARGET_CHANGED",
        ],
    }.items()
    for kind in kinds
}

_count = {"type": "integer", "minimum": 0}
_whole = {"type": "integer", "minimum": 1}
_flag = {"type": "boolean"}
_text = {"type": "string"}
_optional_text = {"type": ["string", "null"]}
_seconds = {"type": "number", "minimum": 0}
_applied = obj({"outcome": {"const": "applied"}}, ["outcome"])
_kind = {"enum": ["directory", "file", "other", "missing"]}


def _list(items):
    return {"type": "array", "items": items}


def _all(properties):
    """An answer that always carries every field."""
    return obj(properties, properties)


_planned = {
    "spec": ref("JobSpec"),
    "cluster_revision": _whole,
    "applied": _all({"project": _optional_text, "presets": _list(string)}),
}
_accepted = {"cluster_revision": _whole, "outcome": {"const": "accepted"}}
_cancelled = _all(
    {"ref": ref("JobRef"), "outcome": {"enum": ["accepted", "already_terminal"]}}
)
_binding = {"cluster": string, "path": file_path, "defaults": ref("Defaults")}
_note = {"note": string}
_preset = _all({"key": identifier, "value": ref("Preset")})

results = {
    "molq.hello": _all(
        {
            "release": string,
            "registry_id": string,
            "runtime_instance_id": string,
            "methods": _list(string),
            "limits": _all({"max_frame_bytes": _whole, "batch_size": _whole}),
        }
    ),
    "schema.discover": {"type": "object"},
    "clusters.list": _list(ref("ClusterRecord")),
    "clusters.get": ref("ClusterRecord"),
    "clusters.register": ref("ClusterRecord"),
    "clusters.update": ref("ClusterRecord"),
    "clusters.close": ref("ClusterRecord"),
    "clusters.remove": _all({"removed": string}),
    "connections.authenticate": _all({"authenticated": _flag}),
    "jobs.validate": _all(_planned),
    "jobs.preview": _all({**_planned, "script": _text}),
    "jobs.submit": {
        "oneOf": [
            _all(
                {"ref": ref("JobRef"), "snapshot": ref("JobSnapshot"), **_accepted},
            ),
            _all(
                {
                    "array_id": string,
                    "refs": _list(ref("JobRef")),
                    "snapshots": _list(ref("JobSnapshot")),
                    **_accepted,
                },
            ),
        ]
    },
    **{
        f"jobs.{name}": ref("ObservationResult")
        for name in ("get", "get_many", "observe", "list", "history")
    },
    "jobs.cancel": _cancelled,
    "jobs.requeue": _all({"ref": ref("JobRef"), "outcome": {"const": "accepted"}}),
    "jobs.cancel_many": _all(
        {
            "results": _list(
                {
                    "oneOf": [
                        _cancelled,
                        _all({"ref": ref("JobRef"), "error": ref("ErrorData")}),
                    ]
                }
            ),
            "partial_failure": _flag,
        }
    ),
    "jobs.queue_wait": _all(
        {
            "since": string,
            "until": string,
            "account_scope": {"const": "current_target_user"},
            "observed_at": string,
            "groups": _list(
                _all(
                    {
                        "partition": _optional_text,
                        "account": _optional_text,
                        "qos": _optional_text,
                        "started": _count,
                        "wait_seconds": {
                            **_all(
                                {"median": _seconds, "p90": _seconds, "max": _seconds}
                            ),
                            "type": ["object", "null"],
                        },
                        "pending": _count,
                        "pending_wait_seconds_max": {"type": ["number", "null"]},
                        "next_estimated_start_at": _optional_text,
                    }
                )
            ),
            "coverage": ref("Coverage"),
        }
    ),
    "logs.read": _all({"text": _text, "next_offset": _count, "bytes_read": _count}),
    "files.transfer": _all({"outcome": {"const": "applied"}, "output": _text}),
    "files.resolve": _all({"path": string}),
    "files.stat": {
        "oneOf": [
            _all({"exists": {"const": False}, "is_symlink": _flag}),
            _all(
                {
                    "exists": {"const": True},
                    "kind": {"enum": ["directory", "file", "other"]},
                    "is_symlink": _flag,
                    "mode": _count,
                    "uid": _count,
                    "gid": _count,
                    "size": _count,
                    "mtime": {"type": "integer"},
                }
            ),
        ]
    },
    "files.list": _all(
        {
            "entries": _list(
                obj(
                    {
                        "name": string,
                        "kind": _kind,
                        "is_symlink": _flag,
                        # Present on request, with with_stat.
                        "size": _count,
                        "mtime": {"type": "integer"},
                    },
                    ["name", "kind", "is_symlink"],
                )
            ),
            "next_after": _optional_text,
        }
    ),
    "files.read": _all({"data": _text, "bytes_read": _count, "next_offset": _count}),
    "files.read_many": _all(
        {
            "items": _list(
                {
                    "oneOf": [
                        _all({"path": file_path, "data": _text}),
                        _all({"path": file_path, "error": ref("ErrorData")}),
                    ]
                }
            )
        }
    ),
    "files.write": _all({"outcome": {"const": "applied"}, "bytes_written": _count}),
    **{
        f"files.{name}": _applied
        for name in (
            "mkdir",
            "remove",
            "rename",
            "touch",
            "chmod",
            "symlink",
        )
    },
    "config.get": _all({"key": identifier, "value": {}}),
    "config.set": _all({"key": identifier, "value": {}}),
    "presets.list": _list(_preset),
    "presets.get": _all(
        {"key": identifier, "value": {"oneOf": [ref("Preset"), {"type": "null"}]}}
    ),
    "presets.set": _preset,
    "presets.remove": _all({"key": identifier, "removed": _flag}),
    "projects.list": _list(
        obj(
            {**_binding, "cluster_name": _optional_text, **_note},
            [*_binding, "cluster_name"],
        )
    ),
    "projects.set": obj({**_binding, **_note}, _binding),
    "projects.remove": _all({"cluster": string, "path": file_path, "removed": _flag}),
    "events.subscribe": _all(
        {"events": _list(ref("ObservedChange")), "cursor": string, "resync": _flag}
    ),
}

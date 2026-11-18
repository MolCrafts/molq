"""External Scheduler protocol schemas for tools/build_contract.py.

The serve process talks to one external Scheduler child process over stdio
JSON-RPC 2.0. These are not public RPC methods; clients never call them.
"""

# Error kinds an external Scheduler may report. The serve process forwards these
# unchanged; any other kind becomes SCHEDULER_UNAVAILABLE (OUTCOME_UNKNOWN for a
# mutation) with the original in context.plugin_kind.
ERROR_KINDS = [
    "SUBMISSION_REJECTED",
    "CANCEL_REJECTED",
    "REQUEUE_REJECTED",
    "RESOURCE_REQUEST_INVALID",
    "EXECUTION_RESOURCE_CONFLICT",
    "SCHEDULER_UNSUPPORTED",
    "SCHEDULER_UNAVAILABLE",
    "AUTH_REQUIRED",
    "PERMISSION_DENIED",
    "CONNECTION_TIMEOUT",
    "TRANSPORT_UNAVAILABLE",
    "INVALID_INPUT",
    "JOB_IDENTITY_MISMATCH",
    "JOB_IDENTITY_UNVERIFIABLE",
    "OUTCOME_UNKNOWN",
]


def plugin_methods(defs, obj, ref, string, identifier, file_path):
    """Add SchedulerJob to defs and return {method: (params, result)}."""
    nullable = {"type": ["string", "null"], "maxLength": 4096}
    digest = {"type": "string", "pattern": "^[0-9a-f]{64}$"}
    timestamp = {"type": "string", "minLength": 1, "maxLength": 64}
    defs["SchedulerJob"] = obj(
        {
            "native_id": defs["JobRef"]["properties"]["native_id"],
            "incarnation": string,
            "state": defs["JobSnapshot"]["properties"]["state"],
            "source": {"enum": ["queue", "accounting"]},
            "raw_state": {"type": "string", "maxLength": 4096},
            "exit_code": {"type": ["integer", "null"]},
            "failure_reason": defs["JobSnapshot"]["properties"]["failure_reason"],
            "native_diagnostic": {"type": "object", "additionalProperties": True},
            "members": {"type": "array", "items": ref("SchedulerJob"), "maxItems": 64},
            **{
                field: nullable
                for field in (
                    "workdir",
                    "name",
                    "comment",
                    "stdout_path",
                    "stderr_path",
                    "submitted_at",
                    "started_at",
                    "ended_at",
                )
            },
        },
        ["native_id", "incarnation", "state", "source", "raw_state"],
    )
    job_map = {
        "type": "object",
        "additionalProperties": ref("SchedulerJob"),
        "maxProperties": 1024,
    }
    job_list = {"type": "array", "items": ref("SchedulerJob"), "maxItems": 1024}
    native_ids = {
        "type": "array",
        "items": defs["JobRef"]["properties"]["native_id"],
        "maxItems": 1024,
    }
    allocation = {
        "spec": ref("JobSpec"),
        "directory": string,
        "allocation_script": {"type": "string", "minLength": 1, "maxLength": 524288},
    }
    scheduler_plugin = {
        "scheduler.hello": (
            obj(
                {
                    "molq_version": string,
                    "contract_sha256": digest,
                    "config": {"type": "object"},
                },
                ["molq_version", "contract_sha256", "config"],
            ),
            obj(
                {"name": identifier, "molq_version": string, "contract_sha256": digest},
                ["name", "molq_version", "contract_sha256"],
            ),
        ),
        "scheduler.validate": (obj({"spec": ref("JobSpec")}, ["spec"]), obj({})),
        "scheduler.render": (
            obj(allocation, list(allocation)),
            obj({"text": {"type": "string", "maxLength": 786432}}, ["text"]),
        ),
        "scheduler.submit": (
            obj({**allocation, "request_key": identifier}, list(allocation)),
            obj({"job": ref("SchedulerJob")}, ["job"]),
        ),
        "scheduler.recover_submission": (
            obj(
                {
                    "directory": string,
                    "native_id": defs["JobRef"]["properties"]["native_id"],
                    "name": identifier,
                    "since": timestamp,
                    "indices": defs["JobArray"]["properties"]["indices"],
                    "request_key": identifier,
                },
                ["directory", "since"],
            ),
            obj({"job": ref("SchedulerJob")}, ["job"]),
        ),
        "scheduler.query_many": (
            obj({"ids": native_ids, "project_root": file_path}, ["ids"]),
            obj({"jobs": job_map}, ["jobs"]),
        ),
        "scheduler.list": (
            obj({"project_root": file_path}),
            obj({"jobs": job_list}, ["jobs"]),
        ),
        "scheduler.history": (
            obj({"ids": native_ids}, ["ids"]),
            obj({"jobs": job_map}, ["jobs"]),
        ),
        "scheduler.history_range": (
            obj({"since": timestamp, "until": timestamp}, ["since", "until"]),
            obj({"jobs": job_list}, ["jobs"]),
        ),
        "scheduler.requeue": (obj({"job": ref("SchedulerJob")}, ["job"]), obj({})),
        "scheduler.connect": (
            obj({"job": ref("SchedulerJob")}, ["job"]),
            obj({"connection": ref("Connection")}, ["connection"]),
        ),
        "scheduler.cancel": (
            obj({"job": ref("SchedulerJob")}, ["job"]),
            obj(
                {
                    "result": obj(
                        {"outcome": {"enum": ["accepted", "already_terminal"]}},
                        ["outcome"],
                    )
                },
                ["result"],
            ),
        ),
    }
    return scheduler_plugin

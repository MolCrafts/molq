/** Equal OOP projections of molq's public RPC contract. */
import { HttpWire, Wire, MolqError, invalidInput } from "./wire.js";
import type { JobSpec as RequestSpec, JobRef, ClusterDefinition, SchedulerName, ObservationResult, JobsListParams, JobsHistoryParams, Preset, Defaults, ClusterRecord, ClustersCloseResult, ClustersListResult, ClustersRemoveResult, FilesTransferResult, JobsCancelResult, JobsCancel_ManyResult, JobsPreviewResult, JobsQueue_WaitResult, JobsRequeueResult, JobsValidateResult, LogsReadResult, MolqHelloResult, ProjectsListResult, ProjectsRemoveResult, ProjectsSetResult } from "./types.js";
export * from "./types.js";
export { HttpWire, MolqError };
export type { Wire };
export type Observation = ObservationResult;
export { bindDestination } from "./decorators.js";
export type { Destination, SubmitOptions } from "./decorators.js";
import { bindDestination, type SubmitOptions, type Destination } from "./decorators.js";
/** Construct one typed command request; allocation defaults remain in the service. */
export type JobSpec = RequestSpec;
export const JobSpec = {
    argv(argv: readonly string[], fields: Pick<RequestSpec, "resources" | "scheduling"> = {}): RequestSpec {
        if (!Array.isArray(argv)) // Spreading a string would make every letter an argument.
            throw invalidInput("Expected a list of arguments; use a shell command unit for a command line");
        return { ...fields, execution: { units: [{ id: "main", command: { kind: "argv", argv: [...argv] } }] } };
    },
};
/** Browser/shared-service destination binding. Node's entry also supports stdio. */
export async function submit(name: string, kindOrOptions?: SchedulerName | "local" | SubmitOptions, options: SubmitOptions = {}): Promise<Destination> {
    const kind = typeof kindOrOptions === "string" ? kindOrOptions : undefined;
    if (typeof kindOrOptions === "object")
        options = kindOrOptions;
    if (!options || typeof options !== "object" || Array.isArray(options))
        throw invalidInput("Submission options must be an object");
    if (!options.endpoint)
        throw invalidInput("Browser submission requires endpoint");
    return bindDestination(new Molq(new HttpWire(options.endpoint, options.token, options.timeout), options.registryId), name, kind, options);
}
export class Molq {
    readonly clusters = new ClusterRegistry(this);
    readonly presets = new Presets(this);
    private hello?: MolqHelloResult;
    private connecting?: Promise<void>;
    constructor(public wire: Wire, public registryId?: string) {
        if (registryId !== undefined && (typeof registryId !== "string" || !registryId)) throw invalidInput("Registry identity must be a nonempty string");
    }
    /** Verify optional registry identity before business RPC. */
    async connect(): Promise<MolqHelloResult> {
        if (!this.hello) {
            this.connecting ??= (async () => {
                const hello = await this.wire.call<MolqHelloResult>("molq.hello");
                if (!hello || typeof hello !== "object" || typeof hello.registry_id !== "string")
                    throw new MolqError({kind: "RUNTIME_UNAVAILABLE", message: "Invalid RPC handshake", outcome: "not_applied", context: {}});
                if (this.registryId && this.registryId !== hello.registry_id)
                    throw new MolqError({ kind: "REGISTRY_MISMATCH", message: "Registry identity mismatch", outcome: "not_applied", context: {} });
                this.hello = hello;
            })();
            try {
                await this.connecting;
            }
            finally {
                this.connecting = undefined;
            }
        }
        return this.hello!;
    }
    async rpc<T = unknown>(method: string, params: Record<string, unknown> = {}): Promise<T> { await this.connect(); return this.wire.call<T>(method, params); }
    /** Select a registered destination without querying it. */
    cluster(name: string, projectRoot?: string): Cluster { return new Cluster(this, name, projectRoot); }
    /** Reconstruct a handle from a copied, registry-qualified reference. */
    job(ref: JobRef): Job { return new Job(this, ref); }
    /** Group copied references for batch operations. */
    jobs(refs: JobRef[]): JobCollection { return new JobCollection(this, refs); }
    /** Release this connection without cancelling accepted allocations. */
    async close(): Promise<void> { try {
        await this.wire.close();
    }
    finally {
        this.hello = undefined;
        this.connecting = undefined;
    } }
}
export class ClusterRegistry {
    constructor(private molq: Molq) { }
    /** Register an explicit destination and return its stable-ID handle. */
    async register(definition: ClusterDefinition): Promise<Cluster> { const value = await this.molq.rpc<{
        id: string;
    }>("clusters.register", definition); return this.molq.cluster(value.id); }
    /** List results through the public RPC contract. */
    list(): Promise<ClustersListResult> { return this.molq.rpc("clusters.list"); }
}
/** Named request fragments that submissions apply explicitly with `presets`. */
export class Presets {
    constructor(private molq: Molq) { }
    /** List presets in name order. */
    list(): Promise<{ key: string; value: Preset }[]> { return this.molq.rpc("presets.list"); }
    /** Read one preset; the value is null when it does not exist. */
    async get(name: string): Promise<Preset | null> { return (await this.molq.rpc<{ value: Preset | null }>("presets.get", { key: name })).value; }
    /** Create or replace one preset; `cluster` limits it to one destination. */
    set(name: string, value: Preset): Promise<{ key: string; value: Preset }> { return this.molq.rpc("presets.set", { key: name, value }); }
    /** Delete one preset. */
    remove(name: string): Promise<{ key: string; removed: boolean }> { return this.molq.rpc("presets.remove", { key: name }); }
}
/** Defaults bound to submissions under one target project directory. */
export class Projects {
    constructor(private molq: Molq, private cluster: string) { }
    /** List this destination's bindings in path order. */
    list(): Promise<ProjectsListResult> { return this.molq.rpc("projects.list", { cluster: this.cluster }); }
    /** Bind defaults, usually the account, to an absolute target project path. */
    set(path: string, defaults: Defaults, note?: string): Promise<ProjectsSetResult> { return this.molq.rpc("projects.set", { cluster: this.cluster, path, defaults, ...(note === undefined ? {} : { note }) }); }
    /** Delete one binding. */
    remove(path: string): Promise<ProjectsRemoveResult> { return this.molq.rpc("projects.remove", { cluster: this.cluster, path }); }
}
type SubmitFlags = { projectRoot?: string; requestKey?: string; presets?: string[] };
export class Cluster {
    readonly projects: Projects;
    constructor(private molq: Molq, public name: string, private projectRoot?: string) { this.projects = new Projects(molq, name); }
    /** Release this connection without cancelling accepted allocations. */
    close(): Promise<void> { return this.molq.close(); }
    /** Answer one bounded SSH authentication prompt; the response is never persisted. */
    authenticate(code: string): Promise<{ authenticated: boolean }> { return this.molq.rpc("connections.authenticate", { cluster: this.name, code }); }
    /** Read the destination definition and revision through RPC. */
    definition(): Promise<ClusterRecord> { return this.molq.rpc("clusters.get", { cluster: this.name }); }
    /** Replace a destination definition using its expected revision. */
    update(definition: ClusterDefinition, expectedRevision: number): Promise<ClusterRecord> { return this.molq.rpc("clusters.update", { cluster: this.name, definition, expected_revision: expectedRevision }); }
    /**
     * Close the machine of a destination with a `lifecycle` now; the next job opens it again.
     * `force` closes it even with unfinished jobs or when it does not answer: jobs running
     * there end as `node_failure`, and waiting jobs open a new machine. It closes the
     * machines of single jobs too, which `machine.jobs` lists.
     */
    closeMachine(options: { force?: boolean } = {}): Promise<ClustersCloseResult> { return this.molq.rpc("clusters.close", { cluster: this.name, ...(options.force ? { force: true } : {}) }); }
    /** Remove a destination definition without cancelling native jobs. */
    remove(expectedRevision: number): Promise<ClustersRemoveResult> { return this.molq.rpc("clusters.remove", { cluster: this.name, expected_revision: expectedRevision }); }
    /**
     * Copy a path from this destination to another with one rsync run; string options pass to
     * rsync unchanged. `{timeoutSeconds}` before them limits the copy: 1 to 3600, 90 when not given.
     * A deadline of the connection that is shorter does not end it. Both destinations must
     * belong to one registry.
     */
    async transfer(sourcePath: string, destination: Cluster, destinationPath: string, ...options: string[] | [limits: { timeoutSeconds?: number }, ...options: string[]]): Promise<FilesTransferResult> {
        if (!(destination instanceof Cluster))
            throw invalidInput("Expected a Cluster destination");
        if (destination.molq !== this.molq && (await destination.molq.connect()).registry_id !== (await this.molq.connect()).registry_id)
            throw new MolqError({ kind: "REGISTRY_MISMATCH", message: "The destinations belong to different registries", outcome: "not_applied", context: {} });
        const [first, ...rest] = options;
        const limits = typeof first === "object" ? first : {};
        return this.molq.rpc("files.transfer", {
            sources: [{ cluster: this.name, path: sourcePath }],
            destination: { cluster: destination.name, path: destinationPath },
            options: typeof first === "object" ? rest : options,
            ...(limits.timeoutSeconds === undefined ? {} : { timeout_seconds: limits.timeoutSeconds }),
        });
    }
    /** Submit one allocation or a native array. A supplied key survives restart. */
    submit(spec: JobSpec & { scheduling?: { array?: undefined } }, options?: SubmitFlags): Promise<Job>;
    submit(spec: JobSpec & { scheduling: { array: NonNullable<NonNullable<JobSpec["scheduling"]>["array"]> } }, options?: SubmitFlags): Promise<JobCollection>;
    submit(spec: JobSpec, options?: SubmitFlags): Promise<Job | JobCollection>;
    async submit(spec: JobSpec, options?: SubmitFlags): Promise<Job | JobCollection> {
        checkSpec(spec);
        const projectRoot = options?.projectRoot ?? this.projectRoot;
        if (!projectRoot)
            throw invalidInput("Submission requires project_root");
        const requestKey = options?.requestKey;
        const value = await this.molq.rpc<{ref: JobRef} | {refs: JobRef[]}>(
            "jobs.submit", { cluster: this.name, spec, project_root: projectRoot, ...(requestKey === undefined ? {} : { request_key: requestKey }), ...presetParams(options?.presets) });
        return "refs" in value ? this.molq.jobs(value.refs) : this.molq.job(value.ref);
    }
    /** Validate schema and native representation without probing resources. */
    async validate(spec: RequestSpec, presets?: string[]): Promise<JobsValidateResult> { checkSpec(spec); return this.molq.rpc("jobs.validate", { cluster: this.name, spec, ...presetParams(presets) }); }
    /** Render one JobSpec without submitting; `applied` names the preferences used. */
    async preview(spec: RequestSpec, projectRoot = this.projectRoot, presets?: string[]): Promise<JobsPreviewResult> {
        checkSpec(spec);
        if (!projectRoot)
            throw invalidInput("Preview requires project_root");
        return this.molq.rpc("jobs.preview", { cluster: this.name, spec, project_root: projectRoot, ...presetParams(presets) });
    }
    /** Summarize the target user's queue waits by native partition, account and QoS. */
    queueWait(window: { since?: string; until?: string } = {}): Promise<JobsQueue_WaitResult> { return this.molq.rpc("jobs.queue_wait", { cluster: this.name, ...window }); }
    /** List known jobs. `coverage.errors` says which machines did not answer; their jobs are missing. With `limit`, pass `next_after` as `after` for the next page. */
    list(filters: Omit<JobsListParams, "cluster"> = {}): Promise<Observation> { return this.molq.rpc("jobs.list", { cluster: this.name, ...(this.projectRoot ? { project_root: this.projectRoot } : {}), ...filters }); }
    /**
     * Query history. `query.source` is `accounting`, or `registry` for a destination with a
     * lifecycle or a scheduler program: the jobs molq submitted, for the 3 days it keeps them.
     */
    history(filters: Omit<Extract<JobsHistoryParams, {
        refs: unknown;
    }>, "cluster"> | Omit<Extract<JobsHistoryParams, {
        since?: unknown;
    }>, "cluster"> = {}): Promise<Observation> { return this.molq.rpc("jobs.history", { cluster: this.name, ...filters }); }
    /** Read a scoped observation and cursor from the service; `changesOnly` leaves the snapshots out. */
    observe(cursor?: string, projectRoot = this.projectRoot, options: { changesOnly?: boolean } = {}): Promise<Observation> { return this.molq.rpc("jobs.observe", { cluster: this.name, ...(projectRoot ? { project_root: projectRoot } : {}), ...observeParams(cursor, options) }); }
}
export class Job {
    readonly ref: JobRef;
    constructor(private molq: Molq, ref: JobRef) { this.ref = { ...ref }; }
    /** Read canonical snapshots with explicit consistency and freshness. */
    status(consistency: "live" | "bounded" | "cached" = "live", maxAge = 5): Promise<Observation> { return this.molq.rpc("jobs.get", { ref: this.ref, consistency, max_age: maxAge }); }
    /** Ask Slurm to restart this incomplete job or array element. */
    requeue(): Promise<JobsRequeueResult> { return this.molq.rpc("jobs.requeue", { ref: this.ref }); }
    /**
     * Request cancellation; acceptance does not confirm completion. A job with a machine of its
     * own that does not answer is ended, and its machine closed.
     */
    cancel(requestKey?: string): Promise<JobsCancelResult> { return this.molq.rpc("jobs.cancel", { ref: this.ref, ...(requestKey === undefined ? {} : { request_key: requestKey }) }); }
    /** Observe until terminal completion; timeout and interval are seconds. */
    wait(timeout = 3600, interval = 1): Promise<Observation> { return this.molq.jobs([this.ref]).wait(timeout, interval); }
    /** Read bounded logs as structured text and offset fields. */
    logs(stream: "stdout" | "stderr" | "gpu" | "watchdog" = "stdout", offset = 0, limit = 262144): Promise<LogsReadResult> { return this.molq.rpc("logs.read", { ref: this.ref, stream, offset, limit }); }
}
export class JobCollection {
    readonly refs: JobRef[];
    constructor(private molq: Molq, refs: JobRef[]) { this.refs = refs.map(ref => ({ ...ref })); }
    /** Read canonical snapshots with explicit consistency and freshness. */
    status(consistency: "live" | "bounded" | "cached" = "live", maxAge = 5): Promise<Observation> { return this.molq.rpc("jobs.get_many", { refs: this.refs, consistency, max_age: maxAge }); }
    /** Request native cancellation; acceptance does not confirm completion. */
    cancel(): Promise<JobsCancel_ManyResult> { return this.molq.rpc("jobs.cancel_many", { refs: this.refs }); }
    /** Read a scoped observation and cursor from the service; `changesOnly` leaves the snapshots out. */
    observe(cursor?: string, options: { changesOnly?: boolean } = {}): Promise<Observation> { return this.molq.rpc("jobs.observe", { refs: this.refs, ...observeParams(cursor, options) }); }
    /** Observe until terminal completion; timeout and interval are seconds. */
    async wait(timeout = 3600, interval = 1): Promise<Observation> {
        if (!Number.isFinite(timeout) || !Number.isFinite(interval) || timeout <= 0 || interval <= 0)
            throw invalidInput("wait timeout/interval must be finite and positive");
        const deadline = performance.now() + timeout * 1000;
        let cursor: string | undefined;
        while (true) {
            const result = await this.observe(cursor);
            cursor = result.cursor;
            if (result.completion.all_confirmed_terminal)
                return result;
            const remaining = deadline - performance.now();
            if (remaining <= 0)
                throw new MolqError({ kind: "WAIT_TIMEOUT", message: "Foreground wait deadline reached", outcome: "not_applied", context: {} });
            await new Promise(resolve => setTimeout(resolve, Math.min(interval * 1000, remaining)));
        }
    }
}
function observeParams(cursor: string | undefined, options: { changesOnly?: boolean }): { cursor?: string; changes_only?: boolean } {
    return { ...(cursor === undefined ? {} : { cursor }), ...(options.changesOnly ? { changes_only: true } : {}) };
}
function presetParams(presets?: string[]): { presets?: string[] } {
    return presets && presets.length > 0 ? { presets: [...presets] } : {};
}
function checkSpec(spec: RequestSpec): void {
    if (!spec || typeof spec !== "object" || Array.isArray(spec) || !("execution" in spec)) {
        throw invalidInput("Expected a JobSpec request");
    }
}

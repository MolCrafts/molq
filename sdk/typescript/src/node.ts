/** Native Node stdio transport calls Runtime, never another client. */
import { type ChildProcessByStdio, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type { Readable, Writable } from "node:stream";
import { MAX_FRAME, MolqError, type Wire, callLimit, connectionError, decodeFrame, encodeRequest, invalidInput, isMutation, unwrap } from "./wire.js";
import { Molq, HttpWire, bindDestination, type SubmitOptions, type Destination, type SchedulerName } from "./index.js";
export * from "./index.js";
export type NodeSubmitOptions = SubmitOptions & {
    registry?: string;
    config?: string;
    command?: string[];
};
/** Bind a callable destination; ordinary Node use starts temporary stdio lazily. */
export async function submit(name: string, kindOrOptions?: SchedulerName | "local" | NodeSubmitOptions, options: NodeSubmitOptions = {}): Promise<Destination> {
    const kind = typeof kindOrOptions === "string" ? kindOrOptions : undefined;
    if (typeof kindOrOptions === "object")
        options = kindOrOptions;
    if (!options || typeof options !== "object" || Array.isArray(options))
        throw invalidInput("Submission options must be an object");
    const { registry, config, command, ...shared } = options;
    if (command !== undefined && (!Array.isArray(command) || !command.length || command.some(part => typeof part !== "string")))
        throw invalidInput("Expected a nonempty command argv");
    const wire = shared.endpoint !== undefined ? new HttpWire(shared.endpoint, shared.token, shared.timeout) : new StdioWire(serveCommand({ registry, config, command }), shared.timeout);
    return bindDestination(new Molq(wire, shared.registryId), name, kind, shared);
}
/** The configuration file in use names the executable, as for the other clients; molq is on PATH otherwise. */
function serveCommand({ registry, config, command }: Pick<NodeSubmitOptions, "registry" | "config" | "command"> = {}): string[] {
    for (const [name, value] of Object.entries({ registry, config }))
        if (value !== undefined && (typeof value !== "string" || !value))
            throw invalidInput(`Expected a nonempty path: ${name}`);
    const argv = command ? [...command] : [configuredExecutable(config) ?? "molq", "serve", "--stdio"];
    if (registry)
        argv.push("--registry", atHome(registry));
    if (config)
        argv.push("--config", atHome(config));
    return argv;
}
/** Reads what a shell would expand on a command line. */
function atHome(path: string): string { return path.startsWith("~/") ? join(homedir(), path.slice(2)) : path; }
function configuredExecutable(config?: string): string | undefined {
    const path = config === undefined ? join(homedir(), ".molcrafts", "molq", "config.json") : atHome(config);
    let text: string;
    try {
        text = readFileSync(path, "utf8");
    }
    catch (error) {
        // Only the default file may be missing.
        if (config === undefined && (error as NodeJS.ErrnoException).code === "ENOENT")
            return undefined;
        throw badConfiguration("Cannot read configuration file", path, error);
    }
    if (/\.ya?ml$/.test(path)) {
        // The executable reads the rest itself. Node has no YAML parser of its own.
        if (/^[^#\n]*\bexecutable["']?\s*:/m.test(text))
            throw badConfiguration("client.executable is read from a JSON configuration file only", path);
        return undefined;
    }
    let client: unknown;
    try {
        client = JSON.parse(text)?.client;
    }
    catch (error) {
        throw badConfiguration("The configuration file is not JSON", path, error);
    }
    const executable = (client as { executable?: unknown } | undefined)?.executable;
    if (executable === undefined)
        return undefined;
    if (typeof executable !== "string" || !executable)
        throw badConfiguration("Client executable must be a nonempty path", path);
    return atHome(executable);
}
function badConfiguration(message: string, path: string, cause?: unknown): MolqError {
    return new MolqError({ kind: "INVALID_INPUT", message, outcome: "not_applied", context: { path, ...(cause instanceof Error ? { detail: cause.message } : {}) } });
}
interface Request {
    id: number;
    payload: string;
    limit: number;
    mutation: boolean;
    resolve: (value: unknown) => void;
    reject: (error: unknown) => void;
}
/** One serve process. It answers one request at a time, so the others wait here and not in its pipe: their time runs when they are sent, and until then they have done nothing. */
export class StdioWire implements Wire {
    private process?: ChildProcessByStdio<Writable, Readable, null>;
    private sequence = 0;
    private waiting: Request[] = [];
    private current?: Request;
    private timer?: ReturnType<typeof setTimeout>;
    private ended = false;
    constructor(private command?: string[], private timeout = 130) {
        if ((command !== undefined && (!command.length || command.some(part => typeof part !== "string"))) || !Number.isFinite(timeout) || timeout <= 0)
            throw invalidInput("Expected a command and finite positive timeout in seconds");
    }
    private start(): ChildProcessByStdio<Writable, Readable, null> {
        if (this.process)
            return this.process;
        const [program, ...args] = this.command ?? serveCommand();
        // Ctrl-C is a signal for this client. The serve process has a group of its own
        // and ends when its input does, after the operation it is working on. On Windows
        // that would open a console window.
        const child = spawn(program, args, { stdio: ["pipe", "pipe", "inherit"], detached: process.platform !== "win32" });
        this.process = child;
        let buffered = Buffer.alloc(0);
        child.stdout.on("data", (chunk: Buffer) => {
            buffered = Buffer.concat([buffered, chunk]);
            let newline: number;
            while ((newline = buffered.indexOf(10)) >= 0) {
                const line = buffered.subarray(0, newline);
                buffered = buffered.subarray(newline + 1);
                this.receive(line);
            }
            if (buffered.length > MAX_FRAME)
                this.end(new Error("RPC response exceeds 1 MiB"));
        });
        child.on("error", error => this.end(error));
        child.on("close", code => this.end(new Error(`The serve process ended${code === null ? "" : ` with exit code ${code}`}`)));
        child.stdin.on("error", error => this.end(error));
        return child;
    }
    private receive(line: Buffer): void {
        const request = this.current;
        let unasked = false;
        try {
            if (line.length > MAX_FRAME)
                throw new Error("RPC response exceeds 1 MiB");
            const response = decodeFrame(new TextDecoder("utf-8", { fatal: true }).decode(line));
            if (response.method === "events" && !("id" in response))
                return;
            if (!request)
                throw new Error("An answer to no request");
            unasked = response.id === null;
            const result = unwrap(response, request.id);
            this.settle();
            request.resolve(result);
        }
        catch (error) {
            if (!(error instanceof MolqError)) {
                this.end(error);
                return;
            }
            this.settle();
            request?.reject(error);
            if (unasked) // serve could not start, and says why once for everybody.
                for (const other of this.waiting.splice(0))
                    other.reject(error);
        }
        this.next();
    }
    private settle(): void { clearTimeout(this.timer); this.current = undefined; }
    /** Send the first waiting request when serve is free. */
    private next(): void {
        if (this.current || !this.waiting.length)
            return;
        let child: ChildProcessByStdio<Writable, Readable, null>;
        try {
            child = this.start();
        }
        catch (error) {
            for (const request of this.waiting.splice(0))
                request.reject(error instanceof MolqError ? error : connectionError(error, false));
            return;
        }
        if (this.ended || child.exitCode !== null || child.signalCode !== null || child.stdin.writableEnded) {
            for (const request of this.waiting.splice(0))
                request.reject(connectionError("RPC session is closed; close before reconnecting", false));
            return;
        }
        const request = this.waiting.shift()!;
        this.current = request;
        this.timer = setTimeout(() => this.end(new Error("No answer in time")), request.limit);
        child.stdin.write(request.payload + "\n");
    }
    /** The session is over: only the request that was sent may have had an effect. */
    private end(cause: unknown): void {
        const sent = this.current;
        this.ended = true;
        this.settle();
        this.process?.kill("SIGKILL");
        sent?.reject(connectionError(cause, sent.mutation));
        for (const request of this.waiting.splice(0))
            request.reject(connectionError(cause, false));
    }
    async call<T>(method: string, params: Record<string, unknown> = {}): Promise<T> {
        const id = ++this.sequence;
        const payload = encodeRequest(id, method, params);
        if (Buffer.byteLength(payload) > MAX_FRAME)
            throw invalidInput("RPC frame exceeds 1 MiB");
        return new Promise<T>((resolve, reject) => {
            this.waiting.push({ id, payload, limit: callLimit(this.timeout, params), mutation: isMutation(method), resolve: value => resolve(value as T), reject });
            this.next();
        });
    }
    /** Let the request that was sent finish, and end the process. */
    async close(): Promise<void> {
        for (const request of this.waiting.splice(0))
            request.reject(connectionError("The connection was closed", false));
        const child = this.process;
        if (!child)
            return;
        child.stdin.end();
        if (child.pid !== undefined && child.exitCode === null && child.signalCode === null)
            await new Promise<void>(resolve => {
                const timer = setTimeout(() => child.kill("SIGKILL"), callLimit(this.timeout, {}));
                child.once("close", () => { clearTimeout(timer); resolve(); });
            });
        this.process = undefined;
        this.ended = false;
    }
}

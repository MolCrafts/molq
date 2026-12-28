/** Compile-time assertions for the callable destination API. */
import {submit, JobSpec, Job, type JobCollection, type JobSpec as RequestSpec} from "@molcrafts/molq";

async function types() {
  const local = await submit("dev", "local", {registry: "registry.db", projectRoot: "/project"});
  const hello = local(function* (name: string) {
    const spec: RequestSpec = JobSpec.argv(["echo", name]);
    const job = yield spec;
    return job;
  });
  const job: Job | JobCollection = await hello("molq");
  if (job instanceof Job) await job.wait(30);
  if (job instanceof Job) {
    const read: number = (await job.logs()).bytes_read;
    void read;
  }
  const revision: number = (await local.definition()).revision;
  void revision;
  const more: string | null | undefined = (await local.list({limit: 10})).next_after;
  void more;
  await local.transfer("/a", local, "/b", {timeoutSeconds: 600}, "-a");
  // @ts-expect-error The limits come before the rsync options.
  await local.transfer("/a", local, "/b", "-a", {timeoutSeconds: 600});
  await submit("box", "shell", {capacity: {cpus: 1}, lifecycle: {command: ["machines"]}, image: {command: ["images"]}});
  const array: JobCollection = await local.submit({
    ...JobSpec.argv(["true"]),
    scheduling: { array: { indices: [0, 1], max_concurrent: 1 } },
  });
  await array.status();
  // @ts-expect-error Decorated calls retain the builder's parameter types.
  await hello(123);
  const double = local((value: number) => value * 2);
  const number: number = await double(3);
  // @ts-expect-error Plain-function result types are preserved.
  const wrong: Job = await double(3);
  await local.close();
  await submit("hpc", {endpoint: "http://127.0.0.1:17891", token: "token"});
}
void types;

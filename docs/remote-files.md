# Files and logs

Each submission writes default stdout and stderr beneath
`<project_root>/.molq/jobs/<run_id>/` on the target. Shell writes its original
launch and exit receipts there too. Slurm arrays use a separate subdirectory
for each element. When the job has ended, molq moves the logs into its registry and removes these
files; what the job itself wrote stays. On PBS and LSF the logs grow while the job
runs as well; what the scheduler reports about the job is in `scheduler.log` there,
which goes with molq's files.

Read ranges through `logs.read`, during the run and after it. Use a [named artifact manifest](api.md#select-named-outputs-with-a-manifest)
to download selected user outputs. See [what is kept](configuration.md#what-is-kept-and-for-how-long).

## Read job output

```python
import json

chunk = job.logs(stream="stdout", offset=0, limit=65536)
print(json.dumps(chunk, ensure_ascii=False))
next_offset = chunk["next_offset"]
```

Use `stream="stderr"` for errors. Read subsequent chunks from `next_offset`.
Each read is bounded to 256 KiB and checks the job reference's identity.

A chunk of `job.logs()` ends with a complete character, so it can be shorter than
`limit`; `bytes_read` 0 means that there is nothing more yet.
`job.logs()` reads the allocation's native output paths. Copy a redirected
stdout or stderr file back with `transfer`.

## Transfer files

`molq transfer` is rsync syntax. Operands are `CLUSTER:PATH` or a local path,
read the way rsync reads `HOST:PATH`: a colon before the first slash names a
registered cluster. Options go to rsync unchanged and nothing is implied, so
write `-a` and `--delete` yourself. A trailing slash means what it means to
rsync.

```sh
molq transfer --transfer-deadline 600 -av --exclude build/ ./inputs/ hpc:/shared/project/inputs/
molq transfer -a hpc:runs/run_01/out.xyz .
```

`CLUSTER:relative` is relative to that login's home. A local path is resolved
against the shell's working directory, and it names the serve host's
filesystem; with a remote `--endpoint`, that is the serve machine. One rsync
run copies between a local path and one remote cluster, or within one host.
Two distinct remote clusters require explicit local staging, as with rsync.
`-e`/`--rsh`, `--rsync-path`, `-M`/`--remote-option` and daemon options belong
to the cluster transport and are rejected. The result carries rsync's stdout
under `output`; of more than 128 KiB only the start and the end are kept. One copy
runs at a time for each cluster, and four in all; other calls go on meanwhile. `--transfer-deadline SECONDS` sets MolQ's
total copy limit from 1 to 3600 seconds (default 90). rsync's own `--timeout`
still controls its I/O timeout. In Python, set `timeout=` on the transfer; the
connection waits for it.

A destination handle keeps the same copy:

```python
local.transfer("/home/you/project/", hpc, "/scratch/you/project/", "-a", "--exclude=build/")
```

In Python, each option is one word with its value attached (`--exclude=build/`).

## Cluster paths

`mq.Path` is a POSIX path that also names its cluster. Path arithmetic keeps
the cluster; I/O goes through the serve process.

```python
import molq as mq

run = mq.Path("hpc:/scratch/you/run_01")
log = run / "out.log"              # Path('hpc:/scratch/you/run_01/out.log')
if log.exists():
    print(log.read_text())
for xyz in run.glob("frames/*.xyz"):
    print(xyz.name, xyz.stat().st_size)
(run / "input.json").write_text("{}")
run.transfer(mq.Path("results/run_01"), "-a")
```

A path without a cluster is local and uses `pathlib`. The methods follow
`pathlib`: `exists`, `is_file`, `is_dir`, `is_symlink`, `stat`, `iterdir`,
`glob`, `rglob`, `read_text`, `read_bytes`, `write_text`, `write_bytes`,
`mkdir`, `touch`, `unlink`, `rmdir`, `rename`, `replace`. Precondition
failures raise the matching `FileNotFoundError`, `FileExistsError`,
`NotADirectoryError`, `IsADirectoryError` or `OSError`; other failures raise
`MolqError`. `mkdir` and `touch` take a `mode` for what they create, less the umask of
the host.

`~` is the home directory of the login on the target. Replacing a file keeps its mode,
and a new file follows the umask. Writing to a link replaces the link.

- `str(path)` is `CLUSTER:PATH` and round-trips through `mq.Path`;
  `as_posix()` is the path on its host. Pickling keeps the cluster.
- A cluster path has no `os.fspath`, so it cannot reach a local `open()` by
  mistake.
- `transfer(destination, *options)` makes `destination` a copy of the path. A
  directory is copied as its contents, `SRC/ DEST/` in rsync terms.
- `stat()` returns mode, uid, gid, size and whole-second mtime; the other
  fields are zero. Writes create missing parent directories. A write larger
  than 256 KiB is staged beside the file and renamed into place. Each listed
  directory costs one RPC, so a deep `rglob` on a cluster is slow.
- Paths use one process-wide `Molq()` unless you bind a client:
  `mq.Path("hpc:/scratch", molq=client)`. Derived paths keep it.

## Scoped application access

Bind paths to the application's own client and allowed root:

```python
with mq.Molq() as client:
    root = mq.Path("hpc:/scratch/team/workspace", molq=client,
                   root="/scratch/team/workspace")
    page = root.list_page(with_stat=True, limit=256)
    batch = root.read_many([(root / "workspace.json").as_posix()])
    root.transfer(mq.Path("downloads/workspace", molq=client), "-a", timeout=3600)
```

Both reads work on a local path too. `list_page` returns `entries` and `next_after`.
Pass `after=page["next_after"]` for the next page. `read_many` accepts destination paths, up to 128 per call,
with 256 KiB per file and 512 KiB total raw content. Each item has `data` or
an `error`; a capacity error never means a truncated success. Root constraints
are checked on the destination, including symlinks inside directory transfers.
With a root, rsync options that name other files (`--backup-dir`, `--log-file`,
`--files-from`, `--link-dest`, merge filters and the like) are refused; write option
names in full. Root constraints limit operations and do not create a separate user
permission system.

For an existing SSH alias that needs a verification response, call
`client.cluster("hpc").authenticate(code)`. The response is used once through a
private temporary helper and is never persisted. Key-based file operations work
directly; they do not require a pre-existing master. Authentication rejection,
connection timeout and an unreachable destination have separate error kinds.

# The job protocol: reports, checkpoints, notices, children

A job talks to the agent on its machine for four things:

- publishing a report;
- committing a checkpoint;
- learning that the machine is being taken back;
- spawning child jobs and following them ([fan-out.md](../fan-out.md)).

All four are plain HTTP on the agent's socket, or a file. Nothing here
needs Python.

You can use the protocol three ways, and all three send the same bytes:

- **`$ZENTHROS_AGENT_BIN job ...`**: the agent binary. Use it from shell,
  Node, Go, Java or R, with no library.
- **The Python SDK** (`zenthros.report`, `@zenthros.phase`,
  `zenthros.preemption`, `zenthros.spawn`, `zenthros.map`).
- **Your own HTTP client**, following the wire format below.

`operator/pkg/jobcli/testdata/wire.json` is one job's exact bodies. Two tests
check against it:

- `TestAgentJobCLICheckpointMatchesSDKWire` and
  `TestAgentJobCLISpawnMatchesSDKWire` (Go) check the CLI;
- `sdk/python/tests/test_job_protocol.py` and `test_fanout.py` check the SDK.

If either one drifts, its test fails.

## Env

| Variable | What it is |
|---|---|
| `ZENTHROS_AGENT_BIN` | The agent binary, on machines (process or container). In a container, it is the host's binary bound read-only at `/usr/local/bin/zenthros-agent`. |
| `ZENTHROS_REPORT_ENDPOINT` | `unix:///var/run/zenthros/agent/reports.sock` on a machine; `http://zenthros-agent.zenthros-system.svc.cluster.local:9445` on Kubernetes. |
| `ZENTHROS_REPORT_TOKEN` | The job's capability token, sent as `Authorization: Bearer <token>`. |
| `ZENTHROS_JOB_ID` | The ZenthrosJob UID. |
| `ZENTHROS_GENERATION` | The lease generation that checkpoints are written under. |
| `ZENTHROS_CHECKPOINT_PREFIX` | Where checkpoints go (`workload.template.artifacts.output`). |
| `ZENTHROS_CHECKPOINT_CURSORS` | Every acked phase: `{"<phase>": {"seq", "uri", "sha256", "complete"}}`. |
| `ZENTHROS_CHECKPOINT_PHASE`, `ZENTHROS_CHECKPOINT_URI`, `ZENTHROS_CHECKPOINT_SEQ`, `ZENTHROS_CHECKPOINT_SHA256`, `ZENTHROS_CHECKPOINT_COMPLETE` | The latest acked cursor. |
| `ZENTHROS_PREEMPT_FILE` | Where the interruption notice appears. |
| `ZENTHROS_ATTEMPT` | 0, then n on the n-th re-run after a process failure. |
| `PYTHON_CPU_COUNT`, `OMP_NUM_THREADS` | In a container (or a pod that is a machine) with a CPU limit: its CPUs, rounded up. In a job's pod: the CPUs the job asked for, unset when it asked for none. The kernel shows the code there all the CPUs of the host, and numpy, torch or a process pool would start one thread or process for each. What the container or the job sets itself stands. |
| `TASK_INDEX`, `TASK_COUNT` | For Independent tasks and for children; see [distributed-vms.md](../distributed-vms.md). |
| `ZENTHROS_PARENT_JOB_ID`, `ZENTHROS_CHILD_GROUP` | In a child: its parent's UID and its group. |
| `ZENTHROS_DATA_OUTPUT` | Where the job writes its outputs. On a machine (a VM, a container of RunPod or Vast.ai), a folder of the job's: its agent saves what is in it to `ZENTHROS_DATA_OUTPUT_URI` before it reports the job's end, and `OUTPUTS_NOT_SAVED` says what it could not. In a pod of a cluster, the URI itself. |
| `ZENTHROS_DATA_OUTPUT_URI` | `workload.template.artifacts.output`. A child's is `<parent output>/children/<group>/<index>`. |
| `ZENTHROS_DATA_INPUT` | `workload.template.artifacts.input`. |
| `ZENTHROS_UPSTREAM_RESULTS` | The result each `spec.dependsOn` job reported, pinned by digest. |
| `ZENTHROS_CACHE_DIR` | Where the artifacts a Prewarm put on the machine are, by the paths it named. |
| `ZENTHROS_SECRETS_DIR` | Where file secrets that name no path are, as `<dir>/<secret-name>/<key>`. |
| `ZENTHROS_ENV_CACHE` | In a container: where the SDK keeps function environments between jobs. |
| `ZENTHROS_RUNNER_SITE` | In a container on a machine with containerd: a read-only folder with the SDK runner's packages for the call's Python, which the agent prepared while the image came down. The runner adds it after the image's own packages. |
| `ZENTHROS_STORE_EXPIRES` | With the hub's store credentials (`AWS_*`, secret type `zenthros-store`): when they stop working, in Unix seconds. Newer ones come from `POST /v1/store-credentials`. |

The job's author may set these:

| Variable | What it is |
|---|---|
| `ZENTHROS_PRODUCER_ID` | Who sends the job's reports; the hostname when unset. |
| `ZENTHROS_JOB_STATE_DIR` | Where the CLI keeps what one run already said between calls. |
| `ZENTHROS_CHECKPOINT_LOCAL_ROOT` | For the SDK: a local directory that `file://` checkpoints map to. |

The SDK sets `ZENTHROS_MAP_ITEMS` on the children of a `map`: where their
items are. In each call's spec it names what its runner needs on the
machine's Python, `ZENTHROS_RUNNER_PACKAGES` (requirements), and for which
Python, `ZENTHROS_RUNNER_PYTHON` (the caller's minor, `3.13`): a machine's
agent prepares them while the image comes down, and a cluster's pod gets uv
to install them with. A call to a class that stays loaded names it in
`ZENTHROS_KEPT`: before the job starts, the machine ends every other class it
keeps (`POST /v1/kept-class`). Its runner sets `ZENTHROS_CALL_MARK` for the function of a call
that went through the hub (its call in the job, not in the store): the
empty object its folder gets before the first thing written there, a
checkpoint or a result too big for its report, by which `ws.clean` knows the
folder for a call's.

`wire.json`'s `job_env` lists every one of them with who sets it, and the
tests hold each setter (the control plane, the agent, a task, a child, the
SDK, a call's spec) to exactly its variables, and the CLI and the SDK to reading no other.

On Kubernetes the agent binary is not in the pod. Use the Python SDK, your
own HTTP client, or copy the binary into your image.

## The CLI

```sh
A="$ZENTHROS_AGENT_BIN"

# Resume: the acked cursor of phase "train", if there is one.
if cur=$("$A" job checkpoint cursor --phase train); then
  uri=$(printf '%s' "$cur" | sed -n 's/.*"uri":"\([^"]*\)".*/\1/p')
  step=$(cat "${uri#file://}")
fi

# Checkpoint. Under a local prefix the CLI copies the file to the next URI.
"$A" job checkpoint commit --phase train --file state.bin

# Under s3:// or gs://, upload it yourself, then commit that URI.
next=$("$A" job checkpoint next --phase train)   # {"seq":3,"uri":"s3://.../train/3"}
aws s3 cp state.bin "$(printf '%s' "$next" | sed -n 's/.*"uri":"\([^"]*\)".*/\1/p')"
"$A" job checkpoint commit --phase train --file state.bin --uri s3://.../train/3

"$A" job checkpoint commit --phase train --file final.bin --complete

# Report. Each call sends the whole snapshot: earlier keys plus these ones.
"$A" job report set epoch=3 loss=0.25 tags='["a","b"]'
"$A" job report set accuracy=0.91 --final --artifact s3://bucket/model=model

# Has the machine been told it is being taken back? Checkpoint now if so.
if "$A" job preempted >/dev/null; then "$A" job checkpoint commit --phase train --file state.bin; fi

"$A" job task    # TASK_INDEX=1, TASK_COUNT=4, ZENTHROS_JOB_ID=..., one per line

# Fan-out. Everything after --cmd is the children's command.
"$A" job spawn --name shards --count 4 --env MODE=fast --cmd python3 work.py --in s3://b/in
"$A" job spawn --name again --count 2 --same      # children run this job's own command
"$A" job children --name shards                   # train-shards-0 Succeeded, one per line
"$A" job children --wait -o json                  # every group; exit 1 if a child failed
```

### What each command does

- `report set`:
  - a `VALUE` that parses as JSON is sent as JSON (`3`, `0.25`, `true`,
    `["a"]`, `'"text"'`); anything else is sent as a string;
  - the CLI keeps what the run has already set in
    `$ZENTHROS_JOB_STATE_DIR` (default `/tmp`), so every call sends a
    complete snapshot, as the SDK's `Report` does.
- `checkpoint commit`:
  - `--seq` defaults to one past the highest seq of the phase, from the
    acked cursor or from this run's last commit;
  - `sha256` is the hash of `--file`, which must be the bytes stored at the
    URI.
- `checkpoint next` prints the seq and URI of the next checkpoint.
- `checkpoint cursor` prints the acked cursor. It exits 1 when the phase has
  none.
- `spawn`:
  - `--name` is the group, a DNS label. `--count` is at least 1. It takes
    exactly one of `--same` or `--cmd`, and flags go before `--cmd`;
  - it prints the children, `<name> <phase>` per line, or their JSON with
    `-o json`. It returns once every child exists;
  - running it again with the same arguments creates nothing and prints the
    same children. That is what a replacement of this job does.
- `children` prints the children of `--name`, or of every group.
- `--wait`, on either one, polls until every child has ended, after 0.5
  seconds first and every 5 at most. A child that ended other than Succeeded prints
  `CHILD_FAILED: <child> ended <phase>: <its message>` on stderr, and the
  exit code is 1.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Done. The agent's answer is on stdout. |
| 1 | Refused or failed. The agent's own words are on stderr, as `CODE: message` (for example `UNAUTHORIZED: job capability token is invalid`). |
| 2 | Usage error. |
| 3 | Checkpoint frozen. A replacement was already submitted from an earlier cursor, so this commit can never land. Stop; the replacement carries on. |

A transient answer is retried, 15 times, 2 seconds apart, as the SDK does:

- connection refused, while the agent restarts;
- 502, 503 or 504.

## Wire

### `POST /v1/reports`

The body is the whole snapshot:

```json
{"apiVersion":"zenthros.ai/v1","kind":"ExecutionReport","job_id":"<uid>",
 "producer_id":"<host>","report_id":"<uuid>","produced_at":"2026-01-02T03:04:05Z",
 "payload":{"epoch":3},"artifacts":[],"final":false}
```

`202` means the report is durable in the agent's spool. See
[execution-report.md](../execution-report.md).

### `POST /v1/checkpoints`

The body:

```json
{"job_id":"<uid>","generation":3,"phase":"train","seq":2,
 "uri":"s3://bucket/p/jobs/<uid>/gen/3/train/2","sha256":"<hex>","complete":false}
```

The URI layout is `<prefix>/jobs/<uid>/gen/<generation>/<phase>/<seq>`.

`generation` is `$ZENTHROS_GENERATION`. A commit on another generation is
refused. A commit without one (or `0`) is judged only by the lease: it is
acked while the job's lease is live on the backend it came from. Send it
always: it is what keeps an older run of the job on the same machine from
moving the cursor.

Answers:

- `202` means the controller persisted the cursor, or the agent holds the
  commit because the controller could not decide it (the link or the
  controller down, its write failed or was cut off). The agent sends a held
  commit again until the controller decides it, in order with the job's
  later commits, so a job that ends during a long controller outage still
  succeeds. The controller's refusal of a held commit reaches only the
  agent's log;
- `409` means it is refused, and nothing of the commit was kept. The
  `error_code` says what to do; the `error` words are for people:
  - `CHECKPOINT_FROZEN`: a replacement already took the cursor
    (`cursor frozen: replacement submitted at T`). No retry lands; stop.
  - `LEASE_NOT_LIVE`: the job's lease is not live. A handover may still
    land: send the same commit again shortly.
  - `REJECTED`: any other refusal (a commit behind the cursor, other bytes
    at an acked seq, a stale generation);
- `503 STORE_UNAVAILABLE` means no decision reached the job and the agent
  could not hold the commit (its spool failed). The commit may have been
  kept. Send the same commit again, or spend the seq: the next commit takes
  the one after. Never commit other bytes at that seq, which is refused when
  the first was kept.

A resumed job loads the acked URI. It never lists the bucket. See
[checkpoints.md](../checkpoints.md).

### `POST /v1/children`

To spawn:

```json
{"job_id":"<uid>","generation":3,"group":"shards","count":4,
 "command":["python3","work.py","--in","s3://b/in"],"env":{"MODE":"fast"}}
```

Or `"same":true` in place of `command`. To list, send `"list":true` and
`"count":0`, and an empty `group` for every group.

The answer, once every child exists:

```json
{"accepted":true,"children":[
 {"group":"shards","index":0,"name":"train-shards-0","phase":"Running","message":""}]}
```

Answers:

- `200` with the children;
- `409` with the controller's refusal, which creates nothing:

  | `error_code` | When |
  |---|---|
  | `SPAWN_QUOTA_EXCEEDED` | Past the per-job or per-workspace limit; the message names the setting. |
  | `LEASE_NOT_LIVE` | The job is over, cancelled, lost its worker, or runs elsewhere or at a later generation. |
  | `NO_GRANDCHILDREN` | A child tried to spawn. |
  | `GROUP_MISMATCH` | The group exists with another count, command or env. |
  | `SPAWN_INVALID` | A bad name or count, neither or both of `command` and `same`, or env Zenthros sets. |
  | `SPAWN_ON_UNTRUSTED_HOST` | The job runs on a host a third party runs (or whose provider is not known) and does not carry `zenthros.ai/spawn-on-untrusted-host`: that host's owner can act as the job. |
  | `NO_ROOM_FOR_CHILDREN` | The children may only run on the place the job holds: its one machine, which runs one job at a time, or a pool of one machine. |
  | `PARENT_NOT_FOUND` | No job has that UID. |
  | `CHILD_CREATE_FAILED` | The API server refused a child; its words follow the child's name. |

- `503` is retryable, with either code:
  - `STORE_UNAVAILABLE`: the controller could not be reached;
  - `LEASE_PENDING`: the job asked in the moment between its start and the
    controller recording its lease (a job that spawns first thing, or a
    replacement's first seat). The CLI and the SDK ask again, like any 503;
- `400` for a body with an unknown field (`backend_id` included: the
  gateway sets it) and `401` for a bad token.

### `POST /v1/store-credentials`

A job whose store credentials are the hub's (secret type `zenthros-store`)
asks for the newest before `ZENTHROS_STORE_EXPIRES`:

```json
{"job_id":"<uid>"}
```

Its agent renews them with the hub at three quarters of each life, for as
long as the job's lease on the machine is live, and answers with the ones it
holds (never cached: `Cache-Control: no-store`):

```json
{"accessKeyId":"ASIA…","secretAccessKey":"…","sessionToken":"…","expires":"2026-12-05T21:00:00Z"}
```

Answers: `200` with them; `409 LEASE_NOT_LIVE` once the hub renews them no
more (the job ended, or runs elsewhere): stop asking; `503` when the hub did
not answer: ask again; `401` for another job's token.

### `POST /v1/upstream-result`

A function call's result may come back in its job's final report instead
of the store: a small call's, with the hub's store. A job that takes that
call as an argument asks its agent for it, by the upstream job's name and
the result's URI (where it would be in the store):

```json
{"job_id":"<uid>","upstream":"<job name>","uri":"s3://…/result.pkl"}
```

The agent asks the controller over its stream (`upstream_result`). The
controller reads the job live and answers only for a job bound to that
machine that reads that upstream's results (its `status.upstreamResults`,
or the pins in its env for a task or a child), from the upstream's
reports. The runner checks the bytes against the digest pinned for the
upstream (`ZENTHROS_UPSTREAM_RESULTS`), as it checks the store's.

Answers: `200` with the result's bytes (`application/octet-stream`);
`404 NOT_CARRIED` when no report brought it: read it from the store; `409
LEASE_NOT_LIVE` for a job not bound here or that does not read that
upstream; `503` when the hub did not answer: ask again; `401` for another
job's token.

### `POST /v1/kept-class`

A function call to a class (`@zenthros.cloud` on a class) runs in a process
that stays between jobs, where the class is loaded. The runner asks its agent
for it:

```json
{"job_id":"<uid>","gone":"","command":["python3","-m","zenthros.remote","keep","…"],"env":{"PATH":"…"}}
```

The agent keeps one process per class, the one the job's `ZENTHROS_KEPT`
names in the job's Workspace: no other Workspace's job is given it. It
answers with the socket of the one it keeps, or starts it from `command` and
`env` and answers once it listens. `gone` is the socket of one that could not
take the call: the agent ends that one first. It also ends them all but the
job's when a job starts, and all of them when it ends itself; an agent that
finds one of an earlier session's at its start ends it.

```json
{"socket":"/…/kept/<n>/s"}
```

Over that socket the runner hands the call, its environment and its own
output (`zenthros.remote.kept`), and ends as the process says the call ended.

On a VM the process is a unit of its own, `zenthros-kept-<class>-<n>.service`,
as the Workspace's user and confined as its jobs; for a job in an image, a
container of that image. The agent reads what is kept, and which job calls it,
from the units: one that restarted finds the same.

Answers: `200` with the socket; `501 CLASS_NOT_KEPT` where a job's process ends
with its place (a pod of a cluster): the runner loads the class for its call
alone; `409` with what the process said when it did not start; `401`
for another job's token.

### Errors

Every refusal has this body:

```json
{"error_code":"UNAUTHORIZED","error":"job capability token is invalid"}
```

The CLI and the SDK pass both fields to the job unchanged.

### The interruption notice

`$ZENTHROS_PREEMPT_FILE` appears when the provider announces that the
machine is being taken back. It holds JSON:
`{"source","action","deadline","notedAt"}`.

A checkpoint committed before the replacement starts is the one the
replacement resumes from.

## Tests

| E2E | Pins |
|---|---|
| `TestShellJobCheckpointsWithAgentCLI` (local VM: a shell job checkpoints, fails, resumes from the cursor and reports) | `TestAgentJobCLICheckpointMatchesSDKWire`, `TestAgentJobCLIReportMatchesSDKWire`, `TestJobCLIAgainstRealReportServer`, `TestJobSeesAgentBin`, `TestAgentBinOutsideSpecHash`, `test_job_protocol.py` |
| `TestShellJobSpawnsChildren`, `TestSpawnQuotaVerbatim` (local VM) | `TestAgentJobCLISpawnMatchesSDKWire`, `TestSpawnRefusalIsVerbatim`, `TestChildrenEndpointForwardsAfterToken`, `test_fanout.py` |

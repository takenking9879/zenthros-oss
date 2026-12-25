# Machines

This file covers where code can run and the machines of a Workspace: `zenthros.targets()` lists them, `zenthros.offers()` says what its templates' machines cost, `zenthros.add_account` rents them in your own account with the provider, `zenthros.create` makes one, `zenthros.attach` connects one you already have, and `zenthros.delete` removes one. Read it before you choose `on=`, or before you size This computer.

`on="local"` needs no machine and no account: it runs in this computer's own container. `create("local")` is the one that joins the hub, so jobs reach it from anywhere.

## zenthros.targets

```python
zenthros.targets(docker="docker")
```

Lists where you can run, before anything runs. It makes nothing. Without a hub login it has one row, `local`: this computer's Docker, with no account. Logged in, it adds what the hub has: your machines, pools, Kubernetes clusters and templates. It shows each machine's CPUs and memory, and an AGENT column with the agent's version when the machines report one. When a machine's agent is not the hub's release, a line under the table says how to update it (`zenthros attach NAME --type local` for a This computer, `zenthros attach NAME` for a VM, which gives the line to paste).

TYPE is `vm`, `container` (This computer is one too) or `k8s`; a pool says `pool`. Templates, which make machines, come in a second table with their PROVIDER and MACHINES: how many of the template's machines the Workspace has and how many it may have (`1/2`). Both kinds count: those made with `create`, and those the template made for a call `on=` it, listed as `<template>-auto-<4 hex>` with when they end (after the template's idle time with no job; there is nothing to delete). A `create` past the limit is refused and names them; a call `on=` the template at its limit waits for one of them. STATUS is `ready`, `busy`, `starting`, `asleep` (a target made from a template with `idle=` that has no machine now: the last one was deleted after its idle time, or none was made yet; the next call makes one), `ending` (its machine is shutting down: its `max_lifetime` passed, or it was deleted), `draining`, `offline` (a machine whose agent is not connected now: it stays listed, with what to do), `unavailable`, `available` (not made yet, and it can be) or `full` (no room for another). A machine runs one job at a time, except a cluster: the calls and a map's tasks sent to one machine wait their turn. CPU and MEM are what one machine of the target has, or would have from the provider's catalog; they never subtract what is in use. The `local` row is the size of the container `on="local"` uses, and how many containers of that size still fit in Docker.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `docker` | `str` | `"docker"` | The container engine to ask about this computer. With the default, the SDK uses `ZENTHROS_ENGINE`, else `docker`, else `podman`. |

**Returns:** a `Targets`: a table in Jupyter, text in a terminal. `targets["name"]` is one `Target` (`KeyError` if there is none), `targets.get("name")` returns `None` instead, `"name" in targets` tests it, iterating gives every `Target`, and `to_pandas()` gives a DataFrame (needs pandas). A `Target`'s `repr` says where each number comes from.

| `Target` field | What it is |
|---|---|
| `name` | The name to pass as `on=` or to `create`. |
| `type`, `status` | What TYPE and STATUS say. |
| `cpu`, `memory_bytes` | One machine's CPUs and memory (0: unknown). |
| `gpu_count`, `gpu_model` | Its GPUs. |
| `available`, `total` | How many machines can be used or made now, of how many. |
| `price` | The price the hub observed (a `dict` with `hourlyRate`, `instanceType`, `region`...), or `None`. |
| `costs` | Whether it bills by the hour. |
| `billed_to` | Whose account a template's machines are made in and billed to: `"the hub's account"`, `"your Vast.ai account 4242"`, one the administrator registered, or `"your own Vast.ai account, once you add it"` where the hub has none (`zenthros.add_account`). `""` for what no template makes. |
| `untrusted_host` | A third party runs its machines (Vast.ai): their owner can read what runs. |
| `agent_version` | The release of its agent; `""` for what has no agent of its own. |
| `reason` | Why it is unavailable or full. |
| `to_dict()` | The row as a script reads it. |

**Raises:** `zenthros.errors.TransientError` when the hub cannot be reached. Docker that is not running is not an error: the `local` row says `unavailable` and why.

```python
import zenthros

print(zenthros.targets())
row = zenthros.targets()["local"]
print(row.cpu, row.memory_bytes, row.status)
```

## zenthros.offers

```python
zenthros.offers(template=None, region=None, cpu=None, memory=None, gpu=None, max_usd_h=None, spot=None, limit=20,
                live=False, min_down_mbps=None, min_up_mbps=None, download_gb=None, upload_gb=None, hours=None)
```

What the Workspace's templates make machines of, cheapest first: each instance type a template allows, in each region and zone it makes machines in, with its CPUs, memory, GPUs and price per hour. Only what a template of the Workspace can make; another provider, region or type is not on offer to it. It makes nothing and asks no cloud: the prices are the hub's catalog's, as the hub last read them, and no key of yours is used. Logged in only. `zenthros offers` says the same, and `--json` as a script reads it.

`live=True` asks what there is now, and can take up to half a minute. It uses no key of yours and makes nothing. With a template, it answers what that template may rent; without one, all there is where the provider says what it has left, and which template of yours may rent it, if any does. How much each provider says differs:

- Vast.ai is a market: its machines are other people's, each with its own price, network, disk and country, so each row is one host. An offer lasts minutes: what you choose is a GPU and a price, and `zenthros.create(TEMPLATE, gpu=, max_usd_h=, download_gb=)` rents the best host still free.
- RunPod says which GPUs it has left, how many (`stock`: `LOW`, `MEDIUM`, `HIGH`) and in which data center, with the least CPUs and memory such a machine has; its CPU types too, for a template that has them. A hub with no RunPod key of its own answers its prices, as the rest.
- The rest (AWS, GCP) answer their prices, read again by the hub; their rows have no `host`.

Before a call on a template that costs money, `offers` tells which of its types fits and what it costs: `zenthros.create(TEMPLATE)` makes a machine of the template's first type, or with `cpus=`, `memory=` and `gpu=` of the cheapest that has it all; a call asks another with `instance_type=`, or the hardware it needs with `cpu=`, `memory=` and `gpu=` ([run.md](run.md)), the same words `offers` filters by.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `template` | `str` | `None` | Only this template's offers. |
| `region` | `str` | `None` | Only there, as the provider names it (`"us-east-2"`), or a country's code (`"CA"`) where a provider places its machines by one. |
| `cpu` | `str` or `int` | `None` | At least this many CPUs on one machine: `8`, `"8"`. |
| `memory` | `str` or number | `None` | At least this much memory: `"32Gi"`, `"512Mi"`, or a number of GiB. |
| `gpu` | `str` or `int` | `None` | A GPU model (`"A10G"`, `"h100"`: any number of them) or how many GPUs (`2`). |
| `max_usd_h` | `float` | `None` | At most this much an hour, in USD. |
| `spot` | `bool` | `None` | `True`: only Spot. `False`: only on-demand. `None`: both. |
| `limit` | `int` | `20` | How many rows, at most 200. |
| `live` | `bool` | `False` | `True`: what could be rented now, asked of the providers. The parameters below need it; the network's and the traffic's are for a market's hosts (Vast.ai) and leave every other provider out. |
| `min_down_mbps`, `min_up_mbps` | `float` | `None` | The least download and upload speed, in megabits per second. |
| `download_gb`, `upload_gb` | `float` | `None` | What the machine will move: a model's weights down, a trained one up. Each host then says how many minutes that takes, at 90 % of the speed it reports, and what it costs; the cheapest session is first, which is often not the cheapest hour. |
| `hours` | `float` | `None` | How long the session is, for its cost: 1 when left out. |

**Returns:** an `Offers`: a table in Jupyter, text in a terminal (TEMPLATE, TYPE, CPU, MEM, GPU, WHERE, BUY, USD/H; `(scarce)` beside a price the cloud says it has little of now). Iterating gives each `Offer`; `more` is how many more matched past `limit`; `catalog` is the catalog's state (`Fresh`, `Partial`, `Stale`, `Unavailable`, `Empty`: anything but `Fresh` is said under the table, as prices may have moved); `unanswered` names the providers whose live search did not answer; `to_pandas()` gives a DataFrame and `to_dict()` what `--json` prints.

| `Offer` field | What it is |
|---|---|
| `template` | The template that makes it. |
| `provider`, `region`, `zone` | Where its machines are made (`zone` `""`: any of the region). |
| `instance_type` | The cloud's machine type. |
| `purchase` | `"Spot"` or `"OnDemand"`. |
| `vcpu`, `memory_gib`, `gpu_model`, `gpu_count` | One machine's hardware, as the catalog says (0 and `""`: not known). |
| `usd_h`, `currency` | Its price per hour. |
| `observed_at` | When the hub saw that price. |
| `capacity` | The cloud's latest capacity signal for it: `"Recommended"`, `"Avoid"` (little of it now), or `""`. |
| `host` | `None`, or a live offer's machine, each field empty where the provider does not say it: `id` and `machine` (the provider's names), `country`, `place`, `stock` (its word for how many are left), `gpu_memory_gib`, `gpu_score` (the market's own index of its GPUs' speed), `cuda`, `reliability`, `disk_gb`, `disk_mbps`, `download_mbps`, `upload_mbps`, `download_per_gb` and `upload_per_gb` (USD), `transfer_minutes`, `traffic_usd` and `session_usd`. |

A live answer's table is another (TEMPLATE, MACHINE, CPU, MEM, DISK, WHERE, DOWN, UP, USD/H and, with what it moves, MOVES IN, TRAFFIC, SESSION); its `catalog` is `"Live"`.

**Raises:** `zenthros.errors.ValidationError` with no hub login; `zenthros.errors.WorkspaceForbidden` when your role in the Workspace does not let you list its machines.

```python
import zenthros

print(zenthros.offers(gpu="A10G", max_usd_h=2))
cheapest = zenthros.offers("aws-spot", cpu=8, memory="32Gi", limit=1)[0]
print(cheapest.instance_type, cheapest.usd_h)
print(zenthros.offers(live=True, gpu="RTX 5090", download_gb=60, min_up_mbps=100))
```

## zenthros.spend

```python
zenthros.spend()
```

What the Workspace's machines spent today, since 00:00 UTC (the ones already deleted too), what the machines up now cost per hour, and each cap the hub's administrator set over them. It makes nothing. `zenthros spend` says the same, and `--json` as a script reads it.

A cap covers the Workspace (`workspace`), a template it makes machines from (`template NAME`), a pool it may name (`pool NAME`), a kind of job (`workload KIND`) or the whole hub (`hub`). Its `used` counts all it covers, so a template's or the hub's cap is shared with other Workspaces. Its `left` is what it leaves a new machine: for a budget, the most that machine may cost per hour (a daily budget also counts the next hour of the machines up); for a count, how many more fit. A machine a cap holds back never starts: `create` raises `zenthros.errors.Refused` with the cap's name, and `create(..., dry_run=True)` names it first.

**Returns:** a `Spend`; its `str` is a few lines of text.

| `Spend` field | What it is |
|---|---|
| `today`, `hourly` | USD spent today, and USD per hour now. |
| `today_cents`, `hourly_cents` | The same, in cents, as the hub counts them. |
| `machines` | How many of the Workspace's machines are up or being made. |
| `since` | The UTC midnight today counts from. |
| `caps` | One `Cap` per limit: `policy`, `scope`, `limit` (`estimatedHourlyCostCents`, `accumulatedDailyCostCents`, `instances`, `gpus`, `vcpus`), `hard` (`False`: it only warns), `max`, `used`, `left`. Money in cents. |
| `to_dict()` | The same as a script reads it. |

**Raises:** `zenthros.errors.WorkspaceForbidden` when your role in the Workspace does not let you read it.

```python
import zenthros

print(zenthros.spend())
for cap in zenthros.spend().caps:
    print(cap.policy, cap.scope, cap.left)
```

## zenthros.accounts

```python
zenthros.accounts()
```

The accounts with a provider that the Workspace's machines may be made in and billed to: its own (`zenthros.add_account`), and any the hub's administrator registered for it. It makes nothing and never says a key. `zenthros account` says the same, and `--json` as a script reads it.

**Returns:** an `Accounts`: a table in Jupyter, text in a terminal (PROVIDER, ACCOUNT, STATUS, WHOSE, MACHINES). Iterating gives each `Account`, `own("vastai")` is the Workspace's own with that provider or `None`, `providers` are those an account can be added of (each a `dict`: `name`, `asks`, `"key"` or `"accountId"`, and `id`, which ID that is), and `to_dict()` is what `--json` prints.

| `Account` field | What it is |
|---|---|
| `provider` | `"aws"`, `"gcp"`, `"runpod"`, `"vastai"`. |
| `status` | `"ready"`; `"checking"` while the hub asks the provider; `"needs setup"` until its owner runs `setup`; `"not ready"`, with why in `reason`: a key that was ended or lacks a permission; `"removing"`. |
| `account_id` | The account, as the provider names it. |
| `setup` | An account added by its ID that is not ready: the command its owner runs in the provider's own shell. `""` for any other. |
| `own` | `True`: the Workspace added it. `False`: the administrator's. |
| `machines` | The Workspace's machines in it, by name. |
| `name` | The hub's name for it. |

**Raises:** `zenthros.errors.WorkspaceForbidden` when your role in the Workspace does not let you list its secrets.

```python
import zenthros

mine = zenthros.accounts().own("vastai")
print(mine.status if mine else "none", mine.reason if mine else "")
```

## zenthros.add_account

```python
zenthros.add_account(provider, key=None, account_id=None)
```

From then on `zenthros.create(TEMPLATE)` makes that provider's machines in the Workspace's own account, and the provider bills them there. `create(..., dry_run=True)` and `targets()` say who pays (`billed_to`). Machines made before stay where they were made. The account is the Workspace's: whoever may create machines in it spends there. The administrator's caps (`zenthros.spend()`) still apply.

What it asks for is the provider's way (`zenthros.accounts().providers`):

- **A key** (Vast.ai, RunPod). The hub tries it with the provider and keeps it only if it works. It goes in the request's body, is kept apart from the Workspace's secrets, and no answer, log or event says it. Given for an account the Workspace already has, it replaces the key. A person adds it: `zenthros account add vastai` asks for it without showing it (`--key -` reads it from stdin).
- **The account's ID** (AWS, GCP). The hub keeps nothing of the account. The `Account` answered is `"needs setup"`, and its `setup` is one command that its owner runs in the provider's own shell (AWS CloudShell, Google Cloud Shell): it makes an identity that only this hub may take on, and a network for the machines with no way in. A person runs it, not an agent. `zenthros account add aws 111122223333` prints it and waits until it ran; from Python, call `add_account` again after it, or look at `zenthros.accounts()`.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `provider` | `str` | | A provider an account can be added of (`zenthros.accounts().providers`): `"vastai"`. |
| `key` | `str` | `None` | An API key of your account there. `None` asks for it, unseen. Never write it in code: read it from a file or a variable. |
| `account_id` | `str` | `None` | For a provider that takes the account's ID, and no key: your AWS account's 12 digits, or your Google Cloud project's ID. |

A Vast.ai key needs `user_read`, `instance_read` and `instance_write`, no more. RunPod's needs to read and write pods.

**Returns:** the `Account`, once the hub said whether it works (it waits up to 60 s; `status` is `"checking"` after that).

**Raises:** `zenthros.errors.ValidationError` when no key is given, the provider asks for the other of the two, or it refuses the key, with its words; `zenthros.errors.Conflict` when the key is of another account and the Workspace still has machines in the one before, or the ID is another than the account's (remove it first); `zenthros.errors.TransientError` when the provider did not answer, and then the key is not kept; `zenthros.errors.WorkspaceForbidden` when your role does not let you write the Workspace's secrets.

```python
import zenthros

print(zenthros.add_account("vastai"))
print(zenthros.add_account("aws", account_id="111122223333").setup)
print(zenthros.create("vast-gpu", dry_run=True).target.billed_to)
```

## zenthros.remove_account

```python
zenthros.remove_account(provider)
```

Removes the Workspace's own account with `provider`, and its key, from the hub. The account at the provider stays as it is: end there the key, or the identity its `setup` made, too. The command line does the same: `zenthros account remove vastai`.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `provider` | `str` | | The provider of the account. |

**Returns:** `None`.

**Raises:** `zenthros.errors.Conflict` while a machine of the Workspace is left in the account, even one shutting down: without the account nobody could end it, so `delete` them first. `zenthros.errors.NotFound` when the Workspace has no account of its own with that provider.

```python
import zenthros

zenthros.remove_account("vastai")
```

## zenthros.create

```python
zenthros.create(target="local", name=None, cpus=None, memory=None, image=None, docker="docker", dry_run=False,
                idle=None, ports=None, max_lifetime="24h", gpu=None, max_usd_h=None, download_gb=None, upload_gb=None)
```

Makes a machine of the Workspace and returns it once it is ready. Every parameter after `target` is keyword-only. A `name` the Workspace already has returns that machine and makes nothing. It needs a hub login, except with `dry_run=True`.

- `"local"`: a container on this computer, joined to the hub as a This computer, Private to the Workspace. Its image is Python of this process's minor version with what a function's runner needs (boto3, cloudpickle, and zstd's backport before 3.14), built here once; `zenthros attach NAME --type local` on one made before brings them with its agent. A function's own packages install where it runs. It waits up to 600 s for the machine, and removes it if it never gets there.
- `"k8s:<cluster>"`: the same container as a pod of a Kubernetes backend of the Workspace (by its name or id). `cpus` and `memory` are its requests and limits, and `gpu` its GPUs, which are that pod's until `zenthros.delete`. It waits up to 600 s; a pod that never gets there is retired, then its job is deleted.
- A template's name (`zenthros.targets()` lists them): a new machine from it, of the template's first type, or of the cheapest with the `cpus=`, `memory=` and `gpu=` asked. It waits up to 1200 s, unless `idle=` is given, and deletes a machine that never comes up. It reaches a bucket of yours with the template's identity, not your key: `zenthros store` checks that the bucket lets it in.
- The name of a machine the Workspace has (attached, or made from a template): that machine, as it is.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `target` | `str` | `"local"` | `"local"`, `"k8s:<cluster>"`, a template's name, or the name of a machine the Workspace has. |
| `name` | `str` | `None` | The machine's name in the Workspace. Without it, a container or pod is named by its backend id, and a template's machine `<template>-<4 hex digits>`. |
| `cpus` | `int` or `float` | `None` | `"local"` and `"k8s:"`: its CPUs. Default 2, or `ZENTHROS_LOCAL_CPUS`. With a template: the least its machine has; the cheapest of the template's types with all that is asked is made. |
| `memory` | `str` or number | `None` | `"local"` and `"k8s:"`: its memory; with a template, the least its machine has. `"8Gi"`, `"512Mi"`, `"4g"`, or a number of GiB. Default `"4Gi"`, or `ZENTHROS_LOCAL_MEMORY`. For `"local"` there is no swap (`--memory-swap` equals `--memory`), so the limit is hard. |
| `image` | `str` | `None` | `"local"`: the container's image (it needs `sh` and `python3`). `"k8s:"`: the pod's image, default `python:<minor>-slim-bookworm`. Refused with a template, which runs its own. |
| `docker` | `str` | `"docker"` | The docker command for `"local"`. |
| `dry_run` | `bool` | `False` | Make nothing: return what would be made or used, its size and price, and what is missing. |
| `idle` | `str` or number | `None` | A template's machine only: `"30m"` or seconds. After that long with no job the machine is deleted, with its disk, on every provider: it is never stopped and kept, so nothing bills while there is none. The next call makes a new one from the template and waits for it to boot, get its agent and install its packages again. `create` then returns at once, and the first call makes the first machine. |
| `ports` | `list` of `int` | `None` | `"local"` only: the ports a Service on it listens on, published to this computer on `127.0.0.1` and no further. Each is 1–65535, never 9446 or 9447 (the agent's own). Ports are set when the container is made. |
| `max_lifetime` | `str`, number or `None` | `"24h"` | A template's machine only: it ends that long after it was made, job or no job, and a job on it ends with `MACHINE_LIFETIME`. Then the machine is deleted with its disk and nothing of it bills; `targets` says `ending` while it shuts down, then its name is gone (with `idle=`, it stays `asleep` and the next call makes a new one). `"24h"`, `"2d"` or seconds. `None` keeps it until `delete`. With `idle=` and this default, no lifetime applies: `idle` ends it. |
| `gpu` | `str` or `int` | `None` | With a template: which of its GPUs the machine has, `"RTX 5090"`; without it, the template's first type. `"k8s:"`: the pod's GPUs, how many (`gpu=1`) or one of a model (`"A10G"`); without it, none. |
| `max_usd_h` | `float` | `None` | A template's machine only: the most it costs an hour, on every provider. Over the template's own cap, the cap applies. With a price list, no type at that price is refused at once; in a market, no host at that price waits, and `create` gives up after 1200 s. |
| `download_gb`, `upload_gb` | `float` | `None` | A template that rents from a market only (Vast.ai; see `offers(live=True)`): what the machine will move. The host rented is the one whose whole session costs least, not the cheapest hour. |

**Returns:** a `zenthros.Machine`, once ready (a template's machine with `idle=`: at once, before any machine exists). With `dry_run=True`, a `zenthros.targetlist.Plan`: `action` (`"create"` or `"use"`), `target`, its CPUs, memory and price, `ok`, `problems`, `offer` (with `cpus=`, `memory=`, `gpu=`, `max_usd_h=`, `download_gb=` or `upload_gb=`: the first `Offer` that has all of it now) and `to_dict()`.

**Raises:**

- `zenthros.errors.ValidationError` when there is no hub login (`zenthros.login()` first); Docker is not running; a size, port or duration is not one; `idle=`, `max_lifetime=`, `ports=`, or (with a template) `image=` is given where it does not apply; the Workspace has no such cluster or target; a template's machine cannot prepare what it was asked; or a container of that name exists without the `ports=` asked (delete it, then create it again with them).
- `zenthros.errors.BackendJoinError` when the image build, `docker run` or the join fails.
- `zenthros.errors.WaitTimeout` when the machine is not ready in time. It is undone first.

```python
import zenthros

box = zenthros.create("local", name="my-box", cpus=4, memory="8Gi")
print(zenthros.create("gcp-gpu", name="gpu-box", dry_run=True))
gpu = zenthros.create("gcp-gpu", name="gpu-box", idle="30m")
print(zenthros.create("vast-gpu", gpu="RTX 5090", max_usd_h=0.80, download_gb=60, dry_run=True))
zenthros.delete(box)
```

## zenthros.delete

```python
zenthros.delete(machine, docker="docker", wait=False)
```

Removes a machine of the Workspace. It retires it at the hub first: no job reaches it, and its tokens end. Then it removes what it ran on: its container on this computer (`docker rm -f`), its pod's job on its cluster, or the template's machine. A template's machine takes about a minute to go: `delete` says so and returns, and `wait=True` waits until it is gone. A VM or container you attached is only retired: Zenthros never stops it, and its agent stops its jobs and exits on its own (one that is offline does when it comes back), so there is nothing to stop first. Jobs still running on it fail now, and a warning says how many. A This computer that is stopped is found and removed too. A machine a template made for a call (`<template>-auto-<4 hex>`) is not deleted: `delete` says when it ends by itself. The command line does the same, and says what is left of the machine: `zenthros detach NAME`.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `machine` | `Machine`, `LocalBackend` or `str` | | What `create()` or `attach()` returned, a `LocalBackend`, or a machine's name or id. |
| `docker` | `str` | `"docker"` | The docker command that removes a container on this computer. |
| `wait` | `bool` | `False` | For a template's machine: wait until it is gone (up to 5 min), not only until it is being deleted. |

**Returns:** `None`.

**Raises:** `zenthros.errors.NotFound` (a `LookupError`) when the Workspace has no machine of that name or id (the message lists the names it has). `zenthros.errors.ValidationError` when there is no hub login.

```python
import zenthros

zenthros.delete("my-box")
```

## zenthros.attach

```python
zenthros.attach(name=None, **kwargs)
```

Connects a machine of yours to the Workspace, as `name`. Its keyword arguments go to `zenthros.attaching.attach`:

```python
zenthros.attach(name=None, type=None, runtime=None, host=None, key=None, ssh="ssh", wait=False, test=True,
                timeout=1200, ask=None, out=None, cpus=None, memory=None)
```

The type decides the installer and how jobs run there:

| `type` | What attach does | How its jobs run |
|---|---|---|
| `"vm"` | The two lines to paste on the VM, or with `host=` it runs them over ssh, as root. | `runtime="containerd"`: in images. `runtime="systemd"`: directly on the machine. |
| `"container"` | The lines for a container that already runs (RunPod, Vast.ai). | As processes in it. |
| `"kubernetes"` (or `"k8s"`) | The lines to run where `kubectl` and `helm` reach the cluster: the first downloads the agent's chart, the second installs it with helm. | As pods. |
| `"local"` | A This computer: `zenthros.create("local", name=, cpus=, memory=)`, then a test run. | As processes, one job at a time. |

`attach` gives two lines to paste on the machine: the hub's installer, with no secret, then the join, whose token works once and ends in about an hour. Before anything, it removes the containers on this computer whose machine the hub no longer has. Zenthros never stops a VM you attached.

What the lines install is Zenthros's agent. A VM, a container or This computer runs the machine agent. A cluster runs the cluster agent, the image `zenthros/agent`: it enrolls the cluster and runs the jobs as pods. Either agent keeps one connection out to the hub, so the machine needs no open port and can be behind NAT. It reaches the hub directly, or through the hub's tailnet when the hub uses one: the hub decides, and the two lines are the same either way.

A name the Workspace already has is that machine, and `type`, `runtime` and `host` are not read:

- A This computer on this computer: if it is stopped, or its agent is not the hub's release, it gets the hub's agent in place and starts with it, its environments kept. With `cpus=` or `memory=` it is resized in place, its environments kept. An update or a resize is refused while a job runs on it.
- A VM or a container: when its agent is not the hub's release, attach writes to `out` the lines to paste on it again. They update the agent and keep the machine and its jobs.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `name` | `str` | `None` | The machine's name in the Workspace. |
| `type` | `str` | `None` | `"vm"`, `"container"`, `"kubernetes"` (or `"k8s"`), `"local"` (or `"this-computer"`). Not given: asked, or with `host=` a VM. |
| `runtime` | `str` | `None` | A VM only: `"containerd"` (jobs in images; it needs 10 GB free) or `"systemd"` (jobs directly; 2 GB). Not given: asked, or with `host=` containerd. |
| `host` | `str` | `None` | `"user@address"`: check the VM over ssh, run the two lines there as root (`sudo -n bash -s`, the script on standard input), and wait. Not for `"kubernetes"` or `"local"`. |
| `key` | `str` | `None` | The ssh private key file for `host=`. |
| `ssh` | `str` | `"ssh"` | The ssh command. |
| `wait` | `bool` | `False` | Without `host=`: wait here until the machine is connected and tested, as the command line does. |
| `test` | `bool` | `True` | Once connected, run a function there and back (a test run). |
| `timeout` | `int` | `1200` | Seconds to wait for the machine to connect. |
| `ask` | callable | `None` | `ask(label, options) -> index`: how a missing `type` or `runtime` is asked. Default: a prompt in the terminal. In a script, give `type=` (and `runtime=` for a VM). |
| `out` | stream | `None` | Where attach writes the lines to paste and its progress, such as `sys.stdout`. `None` writes nothing: then read the lines from the result. |
| `cpus` | `int` or `float` | `None` | This computer only: its CPUs, a hard limit. On a name that exists, its new size. The hub shows whole CPUs. |
| `memory` | `str` | `None` | This computer only: `"8Gi"`, `"512Mi"`, `"4g"`. On a name that exists, its new size. |

**Returns:**

- With no `host=` and `wait=False`: an `AttachCommand`, the two lines to paste. `print(cmd)` shows them.
- With `host=`, `wait=True` or `type="local"`: the `zenthros.Machine`, once connected (and tested, unless `test=False`).
- A name that exists: its `zenthros.Machine`.

| `AttachCommand` | What it is |
|---|---|
| `lines` | The two lines: the installer, then the join. |
| `script()` | Both lines as one script for a root shell. |
| `where()` | Where they run: on the machine, or for a cluster where `kubectl` reaches it. |
| `ends` | When the join ends (`"HH:MM"`). |
| `backend_id` | The machine's id at the hub. |
| `wait(timeout=None, test=True, out=None)` | Wait until the machine is connected and tested; returns the `Machine`. |

**Raises:**

- `zenthros.errors.ValidationError` when there is no hub login; the type or runtime is unknown; `runtime=` is given for something other than a VM; `host=` is given for `"kubernetes"` or `"local"`; `cpus=` or `memory=` is given for something other than This computer; a name that exists is not a container on this computer and `cpus=`/`memory=` were given; a resize or an update would happen while a job runs on it; a VM's checks over ssh fail (no systemd, too little disk, no curl: the message says what to do); or there is no ssh.
- `zenthros.errors.BackendJoinError` when the lines fail over ssh (the token shows as `<token>` in the message), or a This computer does not come back.
- `zenthros.errors.WaitTimeout` when the machine does not connect in `timeout` seconds. Over ssh it is then retired.

```python
import sys
import zenthros

cmd = zenthros.attach("my-vm", type="vm", runtime="containerd")
print(cmd)                      # paste these two lines on my-vm
vm = cmd.wait()                 # the Machine, once connected and tested

gpu = zenthros.attach("gpu-box", host="ubuntu@203.0.113.10", key="~/.ssh/id_ed25519", out=sys.stdout)
here = zenthros.attach("my-box", type="local", cpus=4, memory="8Gi", out=sys.stdout)
```

## zenthros.Machine

One machine of the Workspace. `zenthros.create()` and `zenthros.attach()` return it. Pass it as `on=` to a call, or to `zenthros.delete`. `str(machine)` is its name.

| Field | What it is |
|---|---|
| `name` | Its name in the Workspace. |
| `id` | Its backend id at the hub. |
| `target` | What made it: `"local"`, `"k8s:<cluster>"`, a template's name, or `"external"` for one attached. |
| `container` | Its container on this computer, for a This computer. |
| `pool` | A template's machine: its pool, which jobs reach it by. |
| `labels` | Its labels. |
| `job` | A pod machine: its job on the cluster. |
| `idle` | A template's machine made with `idle=`: how long it stays with no job before it is deleted. |
| `billed_to` | A template's machine: whose account it is made in and billed to. |
| `ports` | A This computer: the ports it publishes to this computer. |
| `completes_image` | Made to run its own image, with the packages it was asked for already added. |
| `update` | From `attach`: the lines that update its agent where it runs, when it is older than the hub's. Empty when it is current. With `out=None` nothing is written, so read them here and give them to the person. |

### Machine.to_dict

```python
machine.to_dict()
```

The machine as a script or an agent reads it. It takes no parameters.

**Returns:** a `dict` with `name`, `id`, `target`, `pool`, `idle` and `ports`.

**Raises:** nothing.

```python
import zenthros

box = zenthros.create("local", name="my-box")
print(box.to_dict())
```

## zenthros.LocalBackend

A container on this computer joined to the Workspace as a backend. `zenthros.create("local")` makes one and returns a `Machine`. Use `LocalBackend` yourself only to choose the container's name and image, or to join a container that already runs: you get one from `LocalBackend.create(...)` or `LocalBackend.attach(...)`. Both need a hub login.

The container `LocalBackend.create` starts has nothing of the host: no privileges (`--cap-drop ALL`, `no-new-privileges`), no mounts, no devices, the default network. It has no swap (`--memory-swap` equals `--memory`), so a job that needs more dies in the container, not this computer. Its jobs run as processes in the image, as the image's user. It starts again when Docker does (`--restart unless-stopped`), and its agent attaches again with its files and environments. One stopped by hand stays stopped until `zenthros attach NAME` starts it. The join's token goes to the container on standard input, never as an argument: it shows in no process list, no `docker inspect` and no error.

| Attribute | What it is |
|---|---|
| `id` | Its backend id at the hub. |
| `workspace` | The Workspace it joined. |
| `container` | The container's name. |
| `created` | `True` when `create` made the container, `False` when `attach` joined one of yours. |
| `docker` | The docker command it uses. |

### LocalBackend.create

```python
zenthros.LocalBackend.create(image, cpus=2, memory="4g", name="", docker="docker", backend_name="", ports=())
```

Starts a container of `image` with `cpus` and `memory` as hard limits, and joins it to the Workspace. Every parameter after `image` is keyword-only. It does not wait for the machine: call `wait_ready()`.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `image` | `str` | | The image. The agent needs `sh` and `python3`; `zenthros.run` also needs cloudpickle and boto3 in it. |
| `cpus` | `int` or `float` | `2` | Its CPUs. |
| `memory` | `str` | `"4g"` | Its memory, as docker reads it (`"4g"`, `"512m"`). |
| `name` | `str` | `""` | The container's name. Default `zenthros-<backend id>`. |
| `docker` | `str` | `"docker"` | The docker command. |
| `backend_name` | `str` | `""` | What the Workspace calls the machine. |
| `ports` | `tuple` of `int` | `()` | Ports a Service of it listens on, published on `127.0.0.1` only. |

**Returns:** the `LocalBackend`, joined.

**Raises:** `zenthros.errors.ValidationError` when there is no hub login or no docker. `zenthros.errors.BackendJoinError` when `docker run` or the join fails; the token is then retired and the container removed.

```python
import zenthros

lb = zenthros.LocalBackend.create("zenthros-pipeline:local", cpus=2, memory="4g", backend_name="my-box")
lb.wait_ready()
```

### LocalBackend.attach

```python
zenthros.LocalBackend.attach(container, docker="docker")
```

Joins a container that is already running. It stays yours: `remove()` retires the machine and stops the agent, not the container.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `container` | `str` | | The running container's name or id. |
| `docker` | `str` | `"docker"` | The docker command. Keyword-only. |

**Returns:** the `LocalBackend`, joined.

**Raises:** `zenthros.errors.ValidationError` when the container is not running, or there is no hub login. `zenthros.errors.BackendJoinError` when the join fails; the token is then retired.

```python
import zenthros

lb = zenthros.LocalBackend.attach("my-container")
```

### LocalBackend.status

```python
lb.status()
```

Each check the hub's list of the Workspace's machines says of it. It takes no parameters.

**Returns:** a `Status` with `registered`, `healthy`, `open` (not draining), `accepting` (its agent has its runtime ready) and `private` (Private to this Workspace only); `waiting_for`, the first check that does not hold (`""` when all do); `ready`; and `backend`, the machine as the hub described it.

**Raises:** `zenthros.errors.TransientError` when the hub cannot be reached.

```python
print(lb.status().waiting_for)
```

### LocalBackend.wait_ready

```python
lb.wait_ready(timeout=300, interval=2)
```

Waits until every check of `status()` holds. A hub that is away for a moment counts as "not ready yet".

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `timeout` | `int` | `300` | Seconds to wait. |
| `interval` | `int` | `2` | Seconds between two looks. |

**Returns:** the machine as the hub last described it (a `zenthros.view.Backend`: `healthy`, `running_jobs`, `cpu`, `memory_bytes`, `agent_version`...).

**Raises:** `zenthros.errors.WaitTimeout` with the check it was waiting for.

```python
backend = lb.wait_ready(timeout=600)
```

### LocalBackend.resize

```python
lb.resize(cpus=None, memory=None)
```

Changes the container's limits in place (`docker update`): its files and environments stay, and it still has no swap. The agent says the new size on its next heartbeat. It does not look at running jobs; `zenthros.attach(NAME, cpus=, memory=)` refuses while one runs.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `cpus` | `int` or `float` | `None` | The new CPUs; `None` keeps them. |
| `memory` | `str` | `None` | The new memory, as docker reads it (`"6g"`); `None` keeps it. |

**Returns:** `None`.

**Raises:** `zenthros.errors.ValidationError` when `docker update` fails.

```python
lb.resize(cpus=4, memory="8g")
```

### LocalBackend.revive

```python
lb.revive()
```

Brings the agent of a container `create` made back as it was: it starts the container if it is stopped, then attaches the agent again with its certificate (it waits up to 120 s). It takes no parameters.

**Returns:** `None`. Call `wait_ready()` after it.

**Raises:** `zenthros.errors.BackendJoinError` with what the agent said when it does not come back.

```python
lb.revive()
```

### LocalBackend.update

```python
lb.update(install, packages=())
```

Updates the agent of a container `create` made, in place: it installs `packages` in the container's Python as root, runs `install` in the container, then restarts the agent. Its files and environments stay. `zenthros attach NAME --type local` does this with the hub's installer when the agent is not the hub's release, and with what a function's runner needs when the container runs Zenthros's image.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `install` | `str` | | A join's installer script. It holds no secret. |
| `packages` | `list[str]` | `()` | pip lines installed first, as root (`python3 -m pip`): what the runner needs. Empty installs nothing. |

**Returns:** `None`.

**Raises:** `zenthros.errors.BackendJoinError` when the installer or the restart fails.

```python
lb.update(installer_script)
```

### LocalBackend.remove

```python
lb.remove()
```

Retires the machine at the hub (its access ends), then removes the container `create` made (`docker rm -f`), or stops the agent in a container `attach` joined. A retire the hub refuses raises and leaves everything as it was. It takes no parameters.

**Returns:** `None`.

**Raises:** the hub's error when it refuses the retire.

```python
lb.remove()
```

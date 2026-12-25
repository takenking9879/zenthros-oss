# Cloud functions

This file covers `@zenthros.cloud` and the `CloudFunction` it makes: one function you call here as usual, and also on another machine with `.remote()`, `.submit()`, `.map()` or `.serve()`; and [on a class](#a-class-that-stays-loaded), whose object stays loaded on the machine between calls. Read it when the same code should run here and elsewhere. The options themselves are `zenthros.run`'s ([run.md](run.md#zenthrosrun)).

## zenthros.cloud

```python
zenthros.cloud(fn=None, idle=None, **options)
```

Marks `fn` as runnable on Zenthros and returns a `CloudFunction`. Use it bare (`@zenthros.cloud`) or with options (`@zenthros.cloud(gpu="A10G", packages=[...])`). The options are [zenthros.run](run.md#zenthrosrun)'s, the defaults of every remote call of the function; a call's own keywords win over them. `on=` here is where every call runs unless the call names another place, and `params=` here are the function's keyword arguments under each call's.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `fn` | function or class | `None` | The function, or [the class](#a-class-that-stays-loaded), when the decorator is used without parentheses. |
| `idle` | `str` or seconds | `None` | For a class only: how long its object stays loaded with no call to it, `"10m"` unless given. |
| `**options` | | | [zenthros.run](run.md#zenthrosrun)'s options: `on`, `cpu`, `memory`, `gpu`, `image`, `env`, `secrets`, `packages`, `requirements`, `code_dir`, `timeout`, `retries`, `retry_on`, `cache`, `params`... (not `dry_run`, which is a call's). |

**Returns:** a `CloudFunction` when `fn` is given, or the class with a remote side when it is one; else a decorator that makes it.

**Raises:** `zenthros.errors.ValidationError` when a name is not one of `zenthros.run`'s options (a typo such as `gpux=`): the function's own keyword arguments go in `params=`. Also for `idle=` on a function. The other values are checked when a call starts.

```python
import zenthros

@zenthros.cloud
def add(a, b):
    return a + b

@zenthros.cloud(cpu="8", memory="32Gi", packages=["polars==1.44.2"])
def rows(path):
    import polars
    return polars.read_parquet(path).height

add(2, 3)                                              # 5, here
add.remote(2, 3, on="my-box")                            # 5, on my-box
rows.remote("gs://my-bucket/zenthros/sales.parquet", on="my-vm")

@zenthros.cloud(on="my-vm", packages=["polars==1.44.2"])
def count(path):
    import polars
    return polars.read_parquet(path).height

count.remote("gs://my-bucket/zenthros/sales.parquet")                 # on my-vm
count.remote("gs://my-bucket/zenthros/sales.parquet", on="my-box")      # on my-box: the call's on= wins
```

## A class that stays loaded

When each call would load the same model again, put the load in a class's `__init__` and decorate the class. The first call loads it on the machine; the next ones find it loaded.

```python
import zenthros

@zenthros.cloud(on="gpu-box", packages=["torch==2.9.0", "diffusers==0.36.0"], idle="20m")
class Painter:
    def __init__(self, model="black-forest-labs/FLUX.1-schnell"):   # once, there: the slow part
        import torch
        from diffusers import AutoPipelineForText2Image
        self.pipe = AutoPipelineForText2Image.from_pretrained(model, torch_dtype=torch.bfloat16).to("cuda")

    def paint(self, text):                                          # each call
        return self.pipe(text, num_inference_steps=4).images[0]

painter = Painter()                        # loads nothing, here or there
painter.paint.remote("a cat")              # loads the model there, and paints
painter.paint.remote("a dog")              # paints
painter.paint.map(["a fish", "a bird"])    # paints both
painter.paint("a fox")                     # with no .remote: here, in an object made here
```

A function may be `async def`: a class's share one event loop, so a client made in it is good for the next call. One that yields is refused: return a list, or tell each part with `zenthros.report`.

Each of its functions is a [CloudFunction](#zenthroscloudfunction): `.remote`, `.submit`, `.map` and `.with_options`, with the class's options as defaults. Each call is a job as any other, with its own log, name, timeout and cost. `Painter.with_options(on="other-box")` is the same class with other options.

What stays between calls is the object and what it put in `self`, also when the program that called it has ended: another program that calls the same class finds it loaded. What each call has of its own: its environment, its folder and its output. So a file `__init__` writes in its folder is not there in the next call: write it in an absolute path, or keep it in `self`. A cloud client `__init__` makes (boto3, google-cloud-storage) has the first call's credentials, which end within the hour: make it in the function, or read and write with `zenthros.files`. A file sent with `upload=`, to a function or to `__init__`, leaves with the call that brought it: read it then, and keep in `self` what you read, not its path.

`__init__` may start a process of its own, a server the functions ask (vLLM, ComfyUI, a database). It lives as long as the object, and what it prints while a call runs is on that call's log.

The class loads again, and the call's log says why, when what it loaded would be another:

- its `__init__` changed, or a function, a constant or a file of the project that `__init__` uses, or the arguments (`Painter("other-model")`);
- a module of the project it imported changed, or a folder of the project it lists or reads;
- its packages, its `env=` or its `secrets=` changed, or its `image=`, `gpu=`, `cpu=` or `memory=`.

Changing or adding another function of the class loads nothing again: the next call takes the new code, over the object already loaded.

It is unloaded, and the next call loads it again, when:

- no call comes for `idle`;
- the machine is about to run anything else, another class or a function: they would share the GPU's memory;
- a call to it is cancelled or passes its `timeout`, or its Python dies (out of memory, say). A function that raises does not unload it.

Calls to it on one machine run one at a time. With `on=` a template, make the machine first (`zenthros.create`) or give `keep=True`: otherwise each call has a machine of its own, and loads the class there. It stays loaded on this computer, on a container (RunPod, Vast.ai, one attached) and on a VM. On a Kubernetes cluster each call is a pod of its own, which loads the class, and its log says so: make one pod a machine with `zenthros.create("k8s:<cluster>", name="painter", gpu=1)`, and with `on="painter"` the class stays loaded there. That pod holds its GPU until `zenthros.delete("painter")`.

`cache=` does not apply to its functions (what they return depends on what the object holds; in a `Pipeline` run with it, such a step always runs), nor does `.serve`: to give other people or programs an address to call, use [zenthros.serve](services.md).

## zenthros.CloudFunction

`@zenthros.cloud` makes it; you do not build one. Calling it, `f(...)`, runs the function here, unchanged. Its methods run it elsewhere. It keeps the function's `__name__`, `__qualname__`, `__doc__` and `__module__`, and the function itself as `__wrapped__`.

Properties:

| Name | What it is |
|---|---|
| `fn` | The function it wraps. |
| `options` | The options given to `@zenthros.cloud`, as a dict. |

### CloudFunction.local

```python
f.local(*args, **kwargs)
```

Runs the function here, in this process: the same as `f(*args, **kwargs)`. Nothing is sent.

No parameters of its own: `*args` and `**kwargs` are the function's.

**Returns:** what the function returns.

**Raises:** what the function raises.

```python
import zenthros

@zenthros.cloud
def add(a, b):
    return a + b

add.local(2, 3)     # 5
```

### CloudFunction.submit

```python
f.submit(*args, on=None, params=None, keep=None, dry_run=False, **kwargs)
```

Starts the function on Zenthros and returns its `RemoteCall` at once, without waiting. It is `zenthros.run(f.fn, *args, ...)` with the decorator's options under the call's own. `**kwargs` holds both [zenthros.run](run.md#zenthrosrun)'s options and the function's keyword arguments: a name that is an option of `zenthros.run` is taken as the option, so pass such an argument in `params=`.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `*args` | any | | The function's positional arguments. |
| `on` | `str`, `Machine` or template name | `None` | Where it runs, as `zenthros.run`'s `on=`: a machine, its name, a template, or `"local"`. Without it: the decorator's `on=`, else `configure(on=)`, else `ZENTHROS_ON`, else `"local"`. |
| `params` | `dict` | `None` | The function's keyword arguments, whatever their names (`memory=`, `timeout=`...), over the decorator's `params=`. |
| `keep` | `bool` | `None` | With `on=` a template: the machine made from it for the call stays after it. Without it, the decorator's `keep=`, else `False`. |
| `dry_run` | `bool` | `False` | Sends nothing and makes nothing: returns a `Plan` of where the call would run, against what the function asks (`.ok`, `.problems`, `.to_dict()`). |
| `**kwargs` | | | [zenthros.run](run.md#zenthrosrun)'s options, and the function's keyword arguments. |

**Returns:** a `RemoteCall` ([results.md](results.md#zenthrosremotecall)); a `Plan` with `dry_run=True`; a cached call with `cache=True` and a kept result.

**Raises:** what `zenthros.run` raises ([run.md](run.md#zenthrosrun)), such as `zenthros.errors.ValidationError` for an option that does not apply.

```python
import zenthros

@zenthros.cloud(cpu="4")
def train(path, depth=4):
    return {"path": path, "depth": depth}

call = train.submit("gs://my-bucket/zenthros/train.parquet", on="my-vm", params={"depth": 6})
print(call.name)            # zr-train-...
model = call.result()
plan = train.submit("gs://my-bucket/zenthros/train.parquet", on="my-vm", dry_run=True)
print(plan.ok, plan.problems)
```

### CloudFunction.remote

```python
f.remote(*args, on=None, params=None, keep=None, dry_run=False, **kwargs)
```

Runs the function on Zenthros and waits for it: `f.submit(...).result()`. It streams the job's log here while it waits. If the wait stops with an error before the job ends, and a machine was made for the job, the job is cancelled, so nothing is left billing.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `*args` | any | | The function's positional arguments. |
| `on` | `str`, `Machine` or template name | `None` | Where it runs, as in `submit`. |
| `params` | `dict` | `None` | The function's keyword arguments, whatever their names. |
| `keep` | `bool` | `None` | With `on=` a template: the machine made from it stays. Without it, the decorator's `keep=`, else `False`. |
| `dry_run` | `bool` | `False` | Returns the `Plan` instead, as in `submit`. |
| `**kwargs` | | | [zenthros.run](run.md#zenthrosrun)'s options, and the function's keyword arguments. |

**Returns:** the function's value; a `Plan` with `dry_run=True`.

**Raises:** what `zenthros.run` raises before it starts, then what `RemoteCall.result` raises: `zenthros.RemoteError` when the code failed, `zenthros.JobFailed` when the platform did ([results.md](results.md#remotecallresult)).

```python
import zenthros

@zenthros.cloud(gpu="A10G", packages=["torch==2.9.0"])
def embed(texts):
    return [len(t) for t in texts]

embed.remote(["a", "bb"], on="gpu-box")
embed.remote(["a", "bb"], on="gpu-box", timeout="20m", retries=2, retry_on=(ConnectionError,))
```

### CloudFunction.map

```python
f.map(items, on=None, shared=None, dry_run=False, **kwargs)
```

Runs the function once per item, a task each, in one job. A dict item is the function's keyword arguments, added to `shared`'s; any other item is its one argument. `on=` is one place, as in `submit`, or a list of places: then the items spread over them, first where `zenthros.targets()` says there is room, one job per place. One job holds at most 256 items: split a longer list into several maps. A machine runs one task at a time (a cluster runs several): on one machine the tasks run one after another, and the map says so once. For many short tasks there, group them into fewer items, each doing several; for them to run at once, give the map several places or a template that makes machines.

| Parameter | Type | Default | What it is |
|---|---|---|---|
| `items` | iterable | required | One task per item. A dict is keyword arguments; anything else is the one argument. `zenthros.grid(...)` makes a list of dicts. |
| `on` | place, or a list of places | `None` | Where the tasks run. A list spreads them, each place once. |
| `shared` | `dict` | `None` | Keyword arguments every dict item gets. A dict item that gives the same name is refused. |
| `dry_run` | `bool` | `False` | Makes nothing: returns how many items each place would take, and its plan (`.counts`, `.ok`, `.problems`). |
| `**kwargs` | | | [zenthros.run](run.md#zenthrosrun)'s machine, environment and failure options, and `name`, `retries`, `retry_on`, `upload`. |

**Returns:** with one place, a `RemoteCall` whose `.result()` is the list of results in the order of `items`, and whose `.outcomes()` gives each item's value or error. With a list of places, a map of several jobs (named `<name>-0`, `<name>-1`...): `.result(timeout=None, return_exceptions=False)` in the order of `items`, `.where` (the place of each item), `.calls`, `.reports()`, `.cost()`, `.cancel()`, `.delete()`. `zenthros.get(name)` brings it back. With `dry_run=True`, the plan.

**Raises:** `zenthros.errors.ValidationError` before anything starts when `items` is empty, `shared` is not a dict or clashes with an item, `on=[]` or a place is named twice, the map's `name` is not lowercase letters, digits and `-` (at most 60) with a list of places, a job would hold more than 256 items, or an option is not one of the above. A map is not cached, kept or snapshotted: `cache=`, `keep=`, `snapshot=`, `fresh=`, `deps=`, `inputs=` and `outputs=` are refused by name, also when they came from `@zenthros.cloud`, and the message says how to call it without them (`f.with_options(cache=False).map(...)`). The decorator's `on=` is the map's place unless `on=` is given, and its `params=` are every task's keyword arguments, as `shared`'s. With a list of places, either every job starts or none is left running.

```python
import zenthros

@zenthros.cloud
def square(x):
    return x * x

square.map([1, 2, 3, 4], on="my-box").result()        # [1, 4, 9, 16]

@zenthros.cloud
def fit(data, learning_rate, leaves):
    return learning_rate * leaves

configs = zenthros.grid(learning_rate=[0.05, 0.1], leaves=[15, 31])
calls = fit.map(configs, on=["my-vm", "my-box"], shared={"data": "gs://my-bucket/zenthros/train.parquet"},
                name="sweep")
print(calls.result(), calls.where)
```

### CloudFunction.serve

```python
f.serve(*args, **kwargs)
```

Runs the function as a Service ([services.md](services.md)): `zenthros.serve(f.fn, *args, ...)` with the decorator's options under the call's own. A decorator option a Service cannot honor (`cache=`, `snapshot=`, `upload=`...) is refused by name, with how to call it without them; a decorator `timeout=` or `retry_on=` is refused by `zenthros.serve`.

No parameters of its own: `*args` are the function's, `**kwargs` are `zenthros.serve`'s.

**Returns:** a `RemoteCall` of a Service: `.url()`, `.logs()`, `.cancel()` ([results.md](results.md#remotecallurl)).

**Raises:** what `zenthros.serve` raises ([services.md](services.md#zenthrosserve)).

```python
import zenthros

@zenthros.cloud(cpu="2")
def api():
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000)
```

```python
service = api.serve(port=8000, on="my-vm")
print(service.url(health="/health"))
service.cancel()
```

### CloudFunction.with_options

```python
f.with_options(**overrides)
```

A new `CloudFunction` of the same function, with the decorator's options and `overrides` over them. The original one does not change.

No parameters of its own: `**overrides` are [zenthros.run](run.md#zenthrosrun)'s options.

**Returns:** a `CloudFunction`.

**Raises:** nothing; the options are checked when a call starts.

```python
import zenthros

@zenthros.cloud(cpu="4")
def train(path):
    return path

big = train.with_options(cpu="16", memory="64Gi")
big.remote("gs://my-bucket/zenthros/train.parquet", on="my-vm")
```

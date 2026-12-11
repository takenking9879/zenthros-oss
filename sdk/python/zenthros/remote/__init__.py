# SPDX-License-Identifier: Apache-2.0

"""Run code on a Zenthros machine and get its result back.

    zenthros.configure(store="s3://acme/calls")                # once: where calls are stored

    call = zenthros.run(fn, *args, on="my-vm", gpu="A10G")      # a function or a zenthros.Task
    call = zenthros.run(["python", "prep.py"], on="my-vm")      # a command
    calls = zenthros.map(fn, items, on="aws-spot")               # a machine per item
    zenthros.gather(call, calls)                                 # results, in order
    zenthros.get("zr-train-1a2b3c").status()                     # from another process
    llm = zenthros.serve("vllm serve m --port 8000", on="gpu-box", port=8000)
    llm.url()                                                    # where it answers, once it does

    @zenthros.cloud(gpu="A10G")
    def train(uri): ...
    train(uri)          # runs here, as before
    train.remote(uri)   # runs on your machine (on=, or the only one) and returns its value

bundle is what travels (the pickled call, the project's .py files, the SDK's
core); call is the caller's side; runner the machine's; options the settings
and values run() takes.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # what an editor sees; each loads on first use
    from zenthros.remote.bundle import (
        MAX_CODE_BYTES,
        is_project_module,
        loaded_packages,
        pack_code,
        python_version,
        sdk_files,
    )
    from zenthros.remote.call import CloudFunction, RemoteCall, _LogFollower, cloud, gather, get, map, run, serve
    from zenthros.remote.callformat import RemoteError, results_pin
    from zenthros.remote.options import PYTHON_ENV, REMOTE_ENV, STORE_ENV, Secret, configure, settings
    from zenthros.remote.runlog import last_failure
    from zenthros.remote.runner import EXIT_ERROR, EXIT_MISMATCH, EXIT_SUPERSEDED, EXIT_TAMPERED, execute
    from zenthros.remote.servicelist import services

# Each name by the module it is in, loaded on first use: `python -m
# zenthros.remote` loads the runner and what it reads, not the caller's side
# (call), which loads the job clients.
_IN = {
    **dict.fromkeys(("MAX_CODE_BYTES", "is_project_module", "loaded_packages", "pack_code", "python_version",
                     "sdk_files"), "bundle"),
    **dict.fromkeys(("CloudFunction", "RemoteCall", "_LogFollower", "cloud", "gather", "get", "map", "run", "serve"),
                    "call"),
    **dict.fromkeys(("RemoteError", "results_pin"), "callformat"),
    **dict.fromkeys(("PYTHON_ENV", "REMOTE_ENV", "STORE_ENV", "Secret", "configure", "settings"), "options"),
    "last_failure": "runlog",
    **dict.fromkeys(("EXIT_ERROR", "EXIT_MISMATCH", "EXIT_SUPERSEDED", "EXIT_TAMPERED", "execute"), "runner"),
    "services": "servicelist",
}


def __getattr__(name):
    if name not in _IN:
        raise AttributeError(f"module 'zenthros.remote' has no attribute {name!r}")
    import importlib

    value = getattr(importlib.import_module(f"zenthros.remote.{_IN[name]}"), name)
    globals()[name] = value
    return value


__all__ = [
    "CloudFunction", "EXIT_ERROR", "EXIT_MISMATCH", "EXIT_SUPERSEDED", "EXIT_TAMPERED", "MAX_CODE_BYTES", "PYTHON_ENV",
    "REMOTE_ENV", "RemoteCall", "RemoteError", "STORE_ENV", "Secret", "cloud", "configure", "execute", "gather",
    "get", "is_project_module", "loaded_packages", "map", "pack_code", "python_version", "results_pin", "run", "sdk_files",
    "serve", "services", "settings",
]

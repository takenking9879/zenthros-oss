# SPDX-License-Identifier: Apache-2.0

"""Job lifecycle against public Zenthros interfaces. Not report ingest."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # what an editor sees; each loads on first use
    from zenthros.jobs import spec
    from zenthros.jobs.client import JobClient, ZctlJobClient, submit
    from zenthros.jobs.fake import FakeJobClient
    from zenthros.jobs.handle import JobHandle, JobStatus, ReportView
    from zenthros.jobs.http import HTTPJobClient
    from zenthros.jobs.spec import Job

# Each name by the module it is in, loaded on first use: a runner reading
# one module of the package (logrecords) loads no client. The machine gets the
# SDK's core without the test client (bundle.sdk_files).
_IN = {"JobClient": "client", "ZctlJobClient": "client", "submit": "client", "FakeJobClient": "fake",
       "JobHandle": "handle", "JobStatus": "handle", "ReportView": "handle", "HTTPJobClient": "http", "Job": "spec"}


def __getattr__(name):
    import importlib

    if name == "spec":
        return importlib.import_module("zenthros.jobs.spec")
    if name not in _IN:
        raise AttributeError(f"module 'zenthros.jobs' has no attribute {name!r}")
    value = getattr(importlib.import_module(f"zenthros.jobs.{_IN[name]}"), name)
    globals()[name] = value
    return value


__all__ = [
    "FakeJobClient",
    "HTTPJobClient",
    "Job",
    "JobClient",
    "JobHandle",
    "JobStatus",
    "ReportView",
    "ZctlJobClient",
    "spec",
    "submit",
]

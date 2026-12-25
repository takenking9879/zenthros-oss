# SPDX-License-Identifier: Apache-2.0

"""An async function's value, for what runs a person's function."""

import inspect

_runner = None


def awaited(value):
    """What value gives when it is an async function's; any other, itself. One
    loop for the whole process: what a class keeps between its calls (a
    client, its connections) is of use only in the loop it was made in."""
    global _runner
    if not inspect.iscoroutine(value):
        return value
    if _runner is None:
        import asyncio  # 20 ms that a plain function does not pay

        _runner = asyncio.Runner()
    return _runner.run(value)

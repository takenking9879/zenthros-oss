# SPDX-License-Identifier: Apache-2.0

"""@zenthros.cloud on a class: the caller's side.

    @zenthros.cloud(on="gpu-box", packages=["torch"])
    class Painter:
        def __init__(self, which="flux"):   # once: loads the model
            self.model = load(which)

        def paint(self, text):              # each call
            return self.model(text)

    painter = Painter()                     # loads nothing
    painter.paint.remote("a cat")           # loads it there, and paints
    painter.paint.remote("a dog")           # paints
    painter.paint("a fish")                 # runs here, in an object made here

Each call is a job as any other. What travels is the class, its arguments and
what says whether the object loaded there can take the call (sent); the
machine's side is zenthros.remote.kept.
"""

import functools
import hashlib
import inspect
import threading
import weakref

from zenthros import errors
from zenthros.remote import bundle
from zenthros.remote.options import seconds

# How long a class stays loaded with no call to it.
IDLE = "10m"

# The objects made here, for the calls that run here. Apart from the object
# they belong to: what travels and what the cache reads is only that.
_here = weakref.WeakKeyDictionary()
_making = threading.Lock()


class CloudClass:
    """A class with a remote side: calling it makes nothing yet, and each of
    its object's functions has .remote(), .submit() and .map() as a function's.
    What __init__ puts in self stays loaded on the machine between calls."""

    def __init__(self, cls, options, idle=IDLE):
        seconds(idle, "idle")
        if options.get("cache"):
            raise errors.ValidationError("cache= is a function's: what a class's functions return depends on what its object holds")
        self.cls, self.options, self.idle = cls, dict(options), idle
        functools.update_wrapper(self, cls, updated=())

    def __call__(self, *args, **kwargs):
        return CloudObject(self, args, kwargs)

    def __mro_entries__(self, bases):
        return (self.cls,)

    def __getattr__(self, name):
        if name.startswith("__") or "cls" not in self.__dict__:
            raise AttributeError(name)
        return getattr(self.cls, name)

    def with_options(self, **overrides):
        """A copy with other options: Painter.with_options(on="gpu-box")."""
        from zenthros.remote.call import cloud

        return cloud(**{**self.options, "idle": self.idle, **overrides})(self.cls)


class CloudObject:
    """An object of a CloudClass, made where its functions run."""

    def __init__(self, of, args, kwargs):
        self._of, self._args, self._kwargs = of, args, kwargs

    def __getattr__(self, name):
        if name.startswith("__") or "_of" not in self.__dict__:
            raise AttributeError(name)
        cls = self._of.cls
        if callable(getattr(cls, name, None)):
            from zenthros.remote.call import CloudFunction

            return CloudFunction(Method(self, name), self._of.options)
        if self in _here:
            return getattr(_here[self], name)
        raise AttributeError(f"{cls.__name__} has no function {name}; what __init__ puts in self is on the machine: "
                             "return it from a function")

    def _made_here(self):
        with _making:
            if self not in _here:
                _here[self] = self._of.cls(*self._args, **self._kwargs)
            return _here[self]


class Method:
    """One function of a CloudObject, as run() and map() take a function."""

    def __init__(self, of, name):
        cls = of._of.cls
        self.of, self.name = of, name
        self.__name__ = self.__qualname__ = f"{cls.__name__}.{name}"
        self.__module__, self.__doc__ = cls.__module__, getattr(cls, name).__doc__

    def __call__(self, *args, **kwargs):
        return getattr(self.of._made_here(), self.name)(*args, **kwargs)

    @property
    def __signature__(self):
        cls = self.of._of.cls
        signature = inspect.signature(getattr(cls, self.name))
        if not inspect.isfunction(inspect.getattr_static(cls, self.name)):
            return signature
        return signature.replace(parameters=list(signature.parameters.values())[1:])  # all but self

    def made_with(self, args, kwargs):
        """This function of an object made with other arguments."""
        return Method(CloudObject(self.of._of, tuple(args), dict(kwargs)), self.name)


def sent(method, variables, workspace, ships_sdk):
    """What a call says of its class (envelope["class"]), but for the arguments
    its object is made with ("init"). variables: the names of its own
    environment and secrets, whose values the object may hold."""
    from zenthros import cache

    of = method.of._of
    return {
        # Which class it is, for the machine to keep one loaded, not another.
        "id": hashlib.sha256(f"{workspace}/{of.cls.__module__}.{of.cls.__qualname__}".encode()).hexdigest()[:16],
        "name": of.cls.__name__,
        "load": cache.load_digest(of.cls, method.of._args, method.of._kwargs),
        "code": cache.code_digest(of.cls),
        "cls": bundle.dumps(of.cls, of.cls),
        "idle": seconds(of.idle, "idle"),
        "variables": sorted(variables),
        "sdk": hashlib.sha256(bundle.core_code()).hexdigest()[:16] if ships_sdk else "",
    }


def again(envelope, name, renewed):
    """The Method of a call sent before, from what it said of its class.
    renewed gives its arguments kept apart as the new call sends them."""
    kept = envelope["class"]
    loads = bundle.cloudpickle().loads
    made = loads(kept["init"])
    args, kwargs = renewed((made["args"], made["kwargs"]))
    return Method(CloudObject(CloudClass(loads(kept["cls"]), {}, kept["idle"]), args, kwargs), name)

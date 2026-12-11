# SPDX-License-Identifier: Apache-2.0

"""What leaves this computer for someone else to read, with its secrets
taken out: values given exactly (the session's token, a job's env values),
and anything shaped like a key, a token, a password or a signature. Each one
becomes <hidden>, and the count says how many. A secret of no known shape
that is not given exactly stays: what leaves is read before it is sent."""

import re

from zenthros import errors

HIDDEN = "<hidden>"
# A value given exactly is hidden only from this length: a shorter one ("1",
# "true") is no secret, and hiding it everywhere would hide the text.
EXACT_FROM = 8

# The shapes of what must not leave: Zenthros keys and join tokens, a
# tailnet key, cloud and service keys and tokens, a private key or
# certificate block (also one the text starts or ends inside), a signed
# URL's signature and session token, a URL's user:password, a bearer, basic
# or token header, a JWT. None matches <hidden>: hiding twice counts once.
_SECRETS = re.compile("|".join((
    r"\bzen_[A-Za-z0-9_\-=]{8,}",
    r"\bzt1_[A-Za-z0-9_.\-]{8,}",
    r"\btskey-[A-Za-z0-9_\-]{8,}",
    r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
    r"\bhf_[A-Za-z0-9]{20,}",
    r"\bsk-[A-Za-z0-9_\-]{20,}",
    r"\bgh[pousr]_[A-Za-z0-9]{20,}",
    r"\bgithub_pat_[A-Za-z0-9_]{20,}",
    r"\bglpat-[A-Za-z0-9_\-]{20,}",
    r"\bxox[abposr]-[A-Za-z0-9\-]{10,}",
    r"\bAIza[0-9A-Za-z_\-]{35}",
    r"\bya29\.[0-9A-Za-z_\-]{20,}",
    r"-----BEGIN [A-Z0-9 ]+-----.*?-----END [A-Z0-9 ]+-----",
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*\Z",
    r"\A(?:[A-Za-z0-9+/=]{16,}\r?\n)+-----END [A-Z0-9 ]+-----",
    r"(?<=X-Amz-Signature=)[A-Za-z0-9%/+=._\-]+",
    r"(?<=X-Amz-Security-Token=)[A-Za-z0-9%/+=._\-]+",
    r"(?<=X-Goog-Signature=)[A-Za-z0-9%/+=._\-]+",
    r"(?<=://)[^/\s:@<\"']+:[^/\s@<\"']+(?=@)",
    r"(?i:(?<=bearer )|(?<=basic )|(?<=token ))[A-Za-z0-9._~+/=\-]{8,}",
    r"\beyJ[A-Za-z0-9_\-]+\.eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]*",
)), re.DOTALL)

# A value set to a name that says it is one: PASSWORD=..., "api_key": "...",
# secret: ...; the name stays.
_ASSIGNED = re.compile(r"(?i)\b([\w.\-]*(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key)"
                       r"[\w.\-]*[\"']?\s*[=:]\s*[\"']?)([^\s\"'&,;<]{8,})")


def text(value, exact=()):
    """(value with each secret in it as <hidden>, how many it hid). exact:
    values hidden wherever they are, whatever their shape, from EXACT_FROM
    characters."""
    hidden = 0
    # The longest first: one that holds another is hidden whole.
    for secret in sorted(exact, key=len, reverse=True):
        if len(secret) >= EXACT_FROM and secret in value:
            hidden += value.count(secret)
            value = value.replace(secret, HIDDEN)
    value, found = _SECRETS.subn(HIDDEN, value)
    value, assigned = _ASSIGNED.subn(lambda m: m.group(1) + HIDDEN, value)
    return value, hidden + found + assigned


def tree(value, exact=()):
    """(value, a structure of dicts, lists and strings, with every string's
    secrets hidden, how many it hid). Keys are names, and stay."""
    if isinstance(value, str):
        return text(value, exact)
    if isinstance(value, dict):
        out, hidden = {}, 0
        for key, item in value.items():
            out[key], found = tree(item, exact)
            hidden += found
        return out, hidden
    if isinstance(value, (list, tuple)):
        out, hidden = [], 0
        for item in value:
            kept, found = tree(item, exact)
            out.append(kept)
            hidden += found
        return out, hidden
    return value, 0


def refuse_if_left(written, exact=()):
    """Raise when written, the text about to leave, still holds an exact
    value: nothing leaves then."""
    if any(secret and len(secret) >= EXACT_FROM and secret in written for secret in exact):
        raise errors.ValidationError("a key would be left in it: nothing was written. Tell Zenthros's maintainers: "
                                     "this is a bug of `zenthros debug`")

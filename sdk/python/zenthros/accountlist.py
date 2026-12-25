# SPDX-License-Identifier: Apache-2.0

"""zenthros.accounts(): the provider accounts the Workspace's machines may be
made in and billed to: its own, and any the hub's administrator registered
for it.

    zenthros.add_account("vastai")                            # asks for its key, unseen
    zenthros.add_account("aws", account_id="111122223333")    # answers what to run there
    zenthros.accounts()                                       # whether each works, and its machines
    zenthros.remove_account("vastai")                         # refused while a machine is left in it

From then on zenthros.create(TEMPLATE) makes that provider's machines in the
Workspace's own account; the administrator's caps still apply. A key goes to
the hub in the request's body and never comes back. Of an account given by its
ID nothing is kept: its owner runs Account.setup in the provider's own shell,
which makes there an identity that only the hub may take on.
"""

import html
import time
from dataclasses import asdict, dataclass, field

from zenthros import errors
from zenthros.targetlist import _table

COLUMNS = ["PROVIDER", "ACCOUNT", "STATUS", "WHOSE", "MACHINES"]
# How long add_account waits for the hub to say whether the account works.
SETTLE_SECONDS = 60
POLL_SECONDS = 1.0
# How long wait_setup waits for the account's owner, and how often it has the
# hub look again.
SETUP_SECONDS = 20 * 60
SETUP_POLL_SECONDS = 15.0
# STATUS, from the API's.
_STATUS = {"Ready": "ready", "Checking": "checking", "NeedsSetup": "needs setup", "NotReady": "not ready", "Removing": "removing"}


@dataclass
class Account:
    """An account with a provider the Workspace's machines may be made in."""

    provider: str
    # ready, checking (the hub is asking the provider), needs setup (run
    # setup), not ready, removing.
    status: str
    # The account as the provider names it; "" until the hub asked it.
    account_id: str = ""
    # Why it is not ready, in the provider's words.
    reason: str = ""
    # What its owner runs in the provider's own shell, until it is ready: an
    # account given by its ID.
    setup: str = ""
    # The Workspace's own; False: the administrator's.
    own: bool = False
    # The Workspace's machines in it.
    machines: list = field(default_factory=list)
    # The hub's name for it.
    name: str = ""

    @classmethod
    def from_api(cls, row):
        return cls(provider=row["provider"], status=_STATUS[row["state"]], account_id=row.get("accountId", ""),
                   reason=row.get("reason", ""), setup=row.get("setup", ""), own=bool(row["own"]), machines=list(row["machines"]), name=row["name"])

    @property
    def ready(self):
        return self.status == "ready"

    def to_dict(self):
        return asdict(self)

    def cells(self):
        return [self.provider, self.account_id or "-", self.status, "yours" if self.own else "the administrator's",
                ", ".join(self.machines) or "-"]


class Accounts:
    """zenthros.accounts()'s answer: a table; iterating gives each Account."""

    def __init__(self, rows, providers=()):
        self.rows = list(rows)
        # Those an account can be added of: {"name", "asks": "key" or
        # "accountId", "id": which ID}.
        self.providers = list(providers)

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)

    def own(self, provider):
        """The Workspace's own account with provider, or None."""
        return next((a for a in self.rows if a.own and a.provider == provider), None)

    def _notes(self):
        notes = [f"{a.provider}: {a.reason}" for a in self.rows if a.reason]
        missing = [p for p in self.providers if self.own(p["name"]) is None]
        if missing:
            notes.append("Add your own: " + ", ".join(f"zenthros account add {p['name']}" + (" ACCOUNT" if p["asks"] == "accountId" else "")
                                                       for p in missing))
        return notes

    def __str__(self):
        head = _table(COLUMNS, [a.cells() for a in self.rows]) if self.rows else "no account yet: machines are made in the hub's, where it has one"
        return "\n\n".join([head, *(["\n".join(self._notes())] if self._notes() else [])])

    __repr__ = __str__

    def _repr_html_(self):
        cells = [COLUMNS, *(a.cells() for a in self.rows)]
        rows = "".join("<tr>" + "".join(f"<td style='text-align:left'>{html.escape(c)}</td>" for c in row) + "</tr>" for row in cells)
        return f"<table>{rows}</table>" + "".join(f"<p>{html.escape(note)}</p>" for note in self._notes())

    def to_dict(self):
        return {"accounts": [a.to_dict() for a in self.rows], "providers": self.providers}


def _read(client):
    answer = client.accounts()
    return Accounts([Account.from_api(row) for row in answer["accounts"]], answer["providers"])


def accounts():
    """The accounts the Workspace's machines may be made in, whether each
    works, and its machines there."""
    from zenthros.remote.options import hub_client

    return _read(hub_client())


def add_account(provider, key=None, *, account_id=None):
    """Make the Workspace's machines of provider in your own account with it.
    Everyone in the Workspace can then make machines there. Returns the
    Account.

    A provider that takes a key (Vast.ai, RunPod): key=None asks for it,
    unseen. The hub tries it with the provider and keeps it only if it works;
    given again, the new one takes its place. One that takes the account's ID
    (AWS: account_id="111122223333"; GCP: the project's): the hub keeps nothing
    of it, and the Account answered says in .setup the command to run in the
    provider's own shell. Once it ran, the same call again, or
    zenthros.accounts(), says it is ready."""
    from zenthros.remote.options import hub_client

    client = hub_client()
    known = {p["name"]: p for p in client.accounts()["providers"]}
    if provider not in known:
        raise errors.ValidationError(f"this hub takes no account of {provider!r}: " +
                                     (f"it takes one of {', '.join(sorted(known))}" if known else "it takes none"))
    by_id = known[provider]["asks"] == "accountId"
    if by_id and (key is not None or not account_id) or not by_id and account_id:
        raise errors.ValidationError(f"{provider} takes " + (f"{known[provider]['id']}, and no key: zenthros account add {provider} ACCOUNT"
                                                             if by_id else f"a key, and no account: zenthros account add {provider}"))
    if by_id:
        return _settled(client, provider, accountId=account_id.strip())
    if key is None:
        import getpass

        key = getpass.getpass(f"{provider} API key (not shown): ")
    if not key.strip():
        raise errors.ValidationError(f"no key given: nothing changed. {provider}'s console makes one")
    return _settled(client, provider, key=key.strip())


def _settled(client, provider, **given):
    """The account given, once the hub said what it found, for up to
    SETTLE_SECONDS."""
    kept = Account.from_api(client.set_account(provider, **given))
    until = time.monotonic() + SETTLE_SECONDS
    while kept.status == "checking" and time.monotonic() < until:
        time.sleep(POLL_SECONDS)
        kept = _read(client).own(provider) or kept
    return kept


def wait_setup(account):
    """account once its owner ran its setup, asking the hub to look again for
    up to SETUP_SECONDS; as it was last found, after them. One the hub took on
    and lacks a permission of ("not ready") is waited for too: the cloud takes
    some minutes to give what the setup just asked it."""
    from zenthros.remote.options import hub_client

    client = hub_client()
    until = time.monotonic() + SETUP_SECONDS
    while account.status in ("needs setup", "checking", "not ready") and time.monotonic() < until:
        time.sleep(SETUP_POLL_SECONDS)
        account = _settled(client, account.provider, accountId=account.account_id)
    return account


def remove_account(provider):
    """Remove the Workspace's own account with provider, and its key, from the
    hub. Refused while a machine of the Workspace is left in it: nobody could
    end it. The account at the provider stays as it is, with the key or the
    identity its owner made there."""
    from zenthros.remote.options import hub_client

    hub_client().delete_account(provider)

# SPDX-License-Identifier: Apache-2.0

"""zenthros.offers(): what the Workspace's templates make machines of, each
type in each place it is made, with its price, cheapest first.

    zenthros.offers()                          # a table in Jupyter, text in a terminal
    zenthros.offers(gpu="A10G", max_usd_h=1.5)
    zenthros.offers("aws-spot", cpu=8, memory="32Gi").to_pandas()

Only what a template of the Workspace can make: a machine of another type,
region or provider is not on offer to it. Prices are the hub's catalog's, as
it last read them from each cloud; the hub asks no cloud for this, and uses
no key of yours. zenthros.create(TEMPLATE) makes a machine of the template's
first type, or with cpus=, memory= and gpu= of the cheapest that has it all;
a call asks a type with instance_type=, or the hardware it needs with cpu=,
memory= and gpu=, the same words offers() filters by.

    zenthros.offers(live=True, gpu="RTX 5090", download_gb=60)

live=True asks the providers now, with no key of yours. One that says what it
has left (Vast.ai, and RunPod where the hub has a key to ask it) answers what
could be rented there, for a market (Vast.ai) each host with its network, its
disk and its place. With what the machine will move, each says how long that
takes there and what it costs, and the cheapest session is first. The rest
answer their prices, read again by the hub.
"""

import html
import math
from dataclasses import asdict, dataclass

from zenthros import errors
from zenthros.targetlist import _PROVIDERS, _rate

MIB_PER_GIB = 1024
DEFAULT_LIMIT = 20
MAX_LIMIT = 200
# The catalog's state on a live search's answer.
LIVE = "Live"
COLUMNS = ["TEMPLATE", "TYPE", "CPU", "MEM", "GPU", "WHERE", "BUY", "USD/H"]
# A live search's: a host's network and disk, and what a session there takes.
LIVE_COLUMNS = ["TEMPLATE", "MACHINE", "CPU", "MEM", "DISK", "WHERE", "DOWN", "UP", "USD/H"]
MOVES_COLUMNS = ["MOVES IN", "TRAFFIC", "SESSION"]
# BUY, from the catalog's purchase option.
_BUY = {"Spot": "spot", "OnDemand": "on-demand"}


@dataclass
class Host:
    """The machine of a live offer: what the provider says of it, and what a
    session there takes and costs. Each is empty where it says none."""

    # The provider's name for the offer, gone when somebody rents it, and for
    # the host.
    id: str
    machine: str
    # The country, by its code; the whole of where it says it is; and how many
    # it says are left.
    country: str
    place: str
    stock: str
    gpu_memory_gib: float
    # The market's own index of how fast its GPUs are.
    gpu_score: float
    cuda: float
    reliability: float
    disk_gb: float
    disk_mbps: float
    # Its network, in megabits per second, and its traffic, in USD per GB.
    download_mbps: float
    upload_mbps: float
    download_per_gb: float
    upload_per_gb: float
    # What the declared GB take and cost, and the whole session.
    transfer_minutes: float
    traffic_usd: float
    session_usd: float

    @classmethod
    def from_api(cls, row):
        return cls(id=row["id"], machine=row.get("machine", ""), country=row.get("country", ""), place=row.get("place", ""),
                   stock=row.get("stock", ""),
                   gpu_memory_gib=row.get("gpuMemoryMiB", 0) / MIB_PER_GIB, gpu_score=row.get("gpuScore", 0), cuda=row.get("cuda", 0),
                   reliability=row.get("reliability", 0), disk_gb=row.get("diskGB", 0), disk_mbps=row.get("diskMBps", 0),
                   download_mbps=row["downloadMbps"], upload_mbps=row["uploadMbps"], download_per_gb=row["downloadPerGB"],
                   upload_per_gb=row["uploadPerGB"], transfer_minutes=row.get("transferMinutes", 0),
                   traffic_usd=row.get("trafficUsd", 0), session_usd=row["sessionUsd"])


@dataclass
class Offer:
    """One type a template makes, in one place, with its price; or, of a live
    search, one host, whose template is "" when none of yours may rent it."""

    template: str
    provider: str
    region: str
    zone: str
    instance_type: str
    purchase: str
    vcpu: int
    memory_gib: float
    gpu_model: str
    gpu_count: int
    usd_h: float
    currency: str
    observed_at: str
    # The catalog's latest capacity signal for it, when one is in force:
    # Recommended or Avoid.
    capacity: str
    # A live offer's machine.
    host: Host = None

    @classmethod
    def from_api(cls, row):
        return cls(template=row["template"], provider=row["provider"], region=row["region"], zone=row.get("zone", ""),
                   instance_type=row["instanceType"], purchase=row["purchase"], vcpu=int(row.get("vcpu", 0)),
                   memory_gib=row.get("memoryMiB", 0) / MIB_PER_GIB, gpu_model=row.get("gpuModel", ""),
                   gpu_count=int(row.get("gpuCount", 0)), usd_h=float(row["hourlyRate"]), currency=row["currency"],
                   observed_at=row["observedAt"], capacity=row.get("capacity", ""),
                   host=Host.from_api(row["host"]) if row.get("host") else None)

    def to_dict(self):
        """The offer for --json and an agent: only the keys with a value."""
        out = {"template": self.template, "provider": self.provider, "region": self.region, "zone": self.zone,
               "instance_type": self.instance_type, "purchase": self.purchase, "cpu": self.vcpu,
               "memory_gib": self.memory_gib, "gpu_model": self.gpu_model, "gpus": self.gpu_count, "usd_h": self.usd_h,
               "currency": self.currency, "observed_at": self.observed_at, "capacity": self.capacity,
               "host": asdict(self.host) if self.host else None}
        return {key: value for key, value in out.items() if value not in ("", 0, None)}

    def cells(self):
        gpu = f"{self.gpu_count}× {self.gpu_model}".strip() if self.gpu_count else "-"
        where = f"{self.region}/{self.zone}" if self.zone else self.region
        mem = f"{self.memory_gib:g}" if self.memory_gib else "-"
        price = _rate(self.usd_h) + ("" if self.currency in ("", "USD") else f" {self.currency}")
        if self.capacity == "Avoid":
            price += " (scarce)"
        return [self.template, self.instance_type, str(self.vcpu or "-"), mem, gpu, where, _BUY.get(self.purchase, self.purchase), price]

    def live_cells(self, moves):
        def said(value, unit):
            return f"{value:.0f} {unit}" if value else "-"

        host = self.host
        machine = f"{self.gpu_count}× {self.gpu_model}" if self.gpu_count else self.instance_type
        cells = [self.template or "-", machine, str(self.vcpu or "-"), f"{self.memory_gib:.0f}" if self.memory_gib else "-"]
        if host is None:
            return [*cells, "-", f"{self.region}/{self.zone}" if self.zone else self.region, "-", "-", _rate(self.usd_h), *(["-"] * 3 if moves else [])]
        cells += [said(host.disk_mbps, "MB/s"), host.place or self.region or "-", said(host.download_mbps, "Mbps"),
                  said(host.upload_mbps, "Mbps"), _rate(self.usd_h)]
        if moves:
            cells += [f"{host.transfer_minutes:.0f} min", _rate(host.traffic_usd), _rate(host.session_usd)]
        return cells


class Offers:
    """zenthros.offers()'s answer: a table, a list of Offer, to_pandas() to
    filter. more is how many more matched past the limit; catalog is the
    catalog's state (Fresh, Partial, Stale, Unavailable, Empty)."""

    def __init__(self, rows, more=0, catalog="", generated_at="", unanswered=()):
        self.rows = list(rows)
        self.more = more
        self.catalog = catalog
        self.generated_at = generated_at
        # The providers whose live search did not answer.
        self.unanswered = list(unanswered)

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)

    def __getitem__(self, index):
        return self.rows[index]

    def _table(self):
        """The table's header and rows: a live search's say each host."""
        if self.catalog != LIVE:
            return COLUMNS, [offer.cells() for offer in self.rows]
        moves = any(offer.host and offer.host.transfer_minutes for offer in self.rows)
        return LIVE_COLUMNS + (MOVES_COLUMNS if moves else []), [offer.live_cells(moves) for offer in self.rows]

    def _notes(self):
        if self.catalog == LIVE:
            notes = [f"{self.more} more: a limit shows up to {MAX_LIMIT}, or ask for more of the host."] if self.more else []
            if self.unanswered:
                notes.append(f"Not here, for it did not answer: {', '.join(_PROVIDERS.get(p, p) for p in self.unanswered)}. Ask again in a minute.")
            return notes
        notes = []
        if self.more:
            notes.append(f"{self.more} more: a limit shows up to {MAX_LIMIT}, or filter by cpu, memory, gpu, price or spot.")
        if self.catalog and self.catalog != "Fresh":
            made = f" (made {self.generated_at})" if self.generated_at else ""
            notes.append(f"The hub's catalog is {self.catalog.lower()}{made}: prices may have moved.")
        return notes

    def __str__(self):
        if not self.rows:
            text = ("Nothing for rent now has all that." if self.catalog == LIVE else
                    "No offers: no template of this Workspace makes a machine that fits, or the hub's catalog prices none.")
        else:
            header, rows = self._table()
            widths = [max(len(str(c)) for c in column) for column in zip(header, *rows)]
            text = "\n".join("   ".join(str(c).ljust(w) for c, w in zip(row, widths)).rstrip() for row in [header, *rows])
        return "\n".join([text, *self._notes()])

    __repr__ = __str__

    def _repr_html_(self):
        header, rows = self._table()
        head = "".join(f"<th style='text-align:left'>{html.escape(h)}</th>" for h in header)
        body = "".join("<tr>" + "".join(f"<td style='text-align:left'>{html.escape(c)}</td>" for c in row) + "</tr>" for row in rows)
        notes = "".join(f"<p>{html.escape(note)}</p>" for note in self._notes())
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{notes}"

    def to_dict(self):
        out = {"offers": [offer.to_dict() for offer in self.rows], "catalog": self.catalog, "generated_at": self.generated_at}
        if self.more:
            out["more"] = self.more
        if self.unanswered:
            out["unanswered"] = self.unanswered
        return out

    def to_pandas(self):
        import pandas as pd

        return pd.DataFrame([{
            "template": o.template, "provider": _PROVIDERS.get(o.provider, o.provider), "region": o.region, "zone": o.zone or None,
            "instance_type": o.instance_type, "purchase": o.purchase, "cpu": o.vcpu or None, "memory_gib": o.memory_gib or None,
            "gpu": o.gpu_count, "gpu_model": o.gpu_model or None, "usd_h": o.usd_h, "capacity": o.capacity or None,
            **(asdict(o.host) if o.host else {}),
        } for o in self.rows])


def offers(template=None, *, region=None, cpu=None, memory=None, gpu=None, max_usd_h=None, spot=None, limit=DEFAULT_LIMIT,
           live=False, min_down_mbps=None, min_up_mbps=None, download_gb=None, upload_gb=None, hours=None):
    """What the Workspace's templates make machines of, cheapest first; or,
    with live=True, what could be rented now, asked of the providers.

    template: only that template's. region: only there, as the provider names
    it ("us-east-2"), or a country's code ("CA") where a provider places its
    machines by one. cpu, memory and gpu, as run() takes
    them, the least one machine has: cpu 8 or "8"; memory "32Gi" or a number
    of GiB; gpu a model ("A10G") or a count, such as 2 or "2". max_usd_h: the most it costs
    an hour. spot: True only Spot, False only on-demand. limit: how many rows
    (20; at most 200).

    With live=True, a template answers what it may rent; without one, all
    there is where the provider says it (Vast.ai, and RunPod on a hub with
    a key to ask it), and which template of yours may rent it. The answer can take up to half a minute.
    With it only, for a market's hosts (Vast.ai): min_down_mbps, min_up_mbps:
    the least the network gives. download_gb, upload_gb: what the machine will
    move (a model's weights): each host then says how long that takes and what
    it costs, and the cheapest session is first. hours: how long the session
    is (1 when left out).
    """
    from zenthros.remote.options import hub_client
    from zenthros.targetlist import GIB, _asks

    only_live = {"minDownMbps": min_down_mbps, "minUpMbps": min_up_mbps, "downloadGB": download_gb, "uploadGB": upload_gb, "hours": hours}
    if not live and any(value is not None for value in only_live.values()):
        raise errors.ValidationError("offers(min_down_mbps=, min_up_mbps=, download_gb=, upload_gb=, hours=) need live=True: "
                                     "the hub's catalog has a price per type, not each host's network")
    milli, size = _asks({"cpu": cpu, "memory": memory})
    if isinstance(gpu, str) and gpu.strip().isdigit():
        gpu = int(gpu)
    model, count = (gpu, None) if isinstance(gpu, str) else (None, gpu)
    answer = hub_client().offers(template=template, region=region, gpu=model or None, gpus=count or None, cpus=math.ceil(milli / 1000) or None,
                                 memory=size / GIB or None, maxUsdH=max_usd_h, spot=spot, limit=limit,
                                 **({"live": True, **only_live} if live else {}))
    return Offers([Offer.from_api(row) for row in answer.get("offers") or []], more=answer.get("more", 0),
                  catalog=answer.get("catalog", ""), generated_at=answer.get("generatedAt", ""), unanswered=answer.get("unanswered") or ())

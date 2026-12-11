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
first type; a call asks a type with instance_type=, or the hardware it
needs with cpu=, memory= and gpu=, the same words offers() filters by.
"""

import html
import math
from dataclasses import dataclass

from zenthros.targetlist import _PROVIDERS, _rate

MIB_PER_GIB = 1024
DEFAULT_LIMIT = 20
MAX_LIMIT = 200
COLUMNS = ["TEMPLATE", "TYPE", "CPU", "MEM", "GPU", "WHERE", "BUY", "USD/H"]
# BUY, from the catalog's purchase option.
_BUY = {"Spot": "spot", "OnDemand": "on-demand"}


@dataclass
class Offer:
    """One type a template makes, in one place, with its price."""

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

    @classmethod
    def from_api(cls, row):
        return cls(template=row["template"], provider=row["provider"], region=row["region"], zone=row.get("zone", ""),
                   instance_type=row["instanceType"], purchase=row["purchase"], vcpu=int(row.get("vcpu", 0)),
                   memory_gib=row.get("memoryMiB", 0) / MIB_PER_GIB, gpu_model=row.get("gpuModel", ""),
                   gpu_count=int(row.get("gpuCount", 0)), usd_h=float(row["hourlyRate"]), currency=row["currency"],
                   observed_at=row["observedAt"], capacity=row.get("capacity", ""))

    def to_dict(self):
        """The offer for --json and an agent: only the keys with a value."""
        out = {"template": self.template, "provider": self.provider, "region": self.region, "zone": self.zone,
               "instance_type": self.instance_type, "purchase": self.purchase, "cpu": self.vcpu,
               "memory_gib": self.memory_gib, "gpu_model": self.gpu_model, "gpus": self.gpu_count, "usd_h": self.usd_h,
               "currency": self.currency, "observed_at": self.observed_at, "capacity": self.capacity}
        return {key: value for key, value in out.items() if value not in ("", 0, None)}

    def cells(self):
        gpu = f"{self.gpu_count}× {self.gpu_model}".strip() if self.gpu_count else "-"
        where = f"{self.region}/{self.zone}" if self.zone else self.region
        mem = f"{self.memory_gib:g}" if self.memory_gib else "-"
        price = _rate(self.usd_h) + ("" if self.currency in ("", "USD") else f" {self.currency}")
        if self.capacity == "Avoid":
            price += " (scarce)"
        return [self.template, self.instance_type, str(self.vcpu or "-"), mem, gpu, where, _BUY.get(self.purchase, self.purchase), price]


class Offers:
    """zenthros.offers()'s answer: a table, a list of Offer, to_pandas() to
    filter. more is how many more matched past the limit; catalog is the
    catalog's state (Fresh, Partial, Stale, Unavailable, Empty)."""

    def __init__(self, rows, more=0, catalog="", generated_at=""):
        self.rows = list(rows)
        self.more = more
        self.catalog = catalog
        self.generated_at = generated_at

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)

    def __getitem__(self, index):
        return self.rows[index]

    def _notes(self):
        notes = []
        if self.more:
            notes.append(f"{self.more} more: a limit shows up to {MAX_LIMIT}, or filter by cpu, memory, gpu, price or spot.")
        if self.catalog and self.catalog != "Fresh":
            made = f" (made {self.generated_at})" if self.generated_at else ""
            notes.append(f"The hub's catalog is {self.catalog.lower()}{made}: prices may have moved.")
        return notes

    def __str__(self):
        if not self.rows:
            text = "No offers: no template of this Workspace makes a machine that fits, or the hub's catalog prices none."
        else:
            header, rows = COLUMNS, [offer.cells() for offer in self.rows]
            widths = [max(len(str(c)) for c in column) for column in zip(header, *rows)]
            text = "\n".join("   ".join(str(c).ljust(w) for c, w in zip(row, widths)).rstrip() for row in [header, *rows])
        return "\n".join([text, *self._notes()])

    __repr__ = __str__

    def _repr_html_(self):
        head = "".join(f"<th style='text-align:left'>{html.escape(h)}</th>" for h in COLUMNS)
        body = "".join("<tr>" + "".join(f"<td style='text-align:left'>{html.escape(c)}</td>" for c in offer.cells()) + "</tr>"
                       for offer in self.rows)
        notes = "".join(f"<p>{html.escape(note)}</p>" for note in self._notes())
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{notes}"

    def to_dict(self):
        out = {"offers": [offer.to_dict() for offer in self.rows], "catalog": self.catalog, "generated_at": self.generated_at}
        if self.more:
            out["more"] = self.more
        return out

    def to_pandas(self):
        import pandas as pd

        return pd.DataFrame([{
            "template": o.template, "provider": _PROVIDERS.get(o.provider, o.provider), "region": o.region, "zone": o.zone or None,
            "instance_type": o.instance_type, "purchase": o.purchase, "cpu": o.vcpu or None, "memory_gib": o.memory_gib or None,
            "gpu": o.gpu_count, "gpu_model": o.gpu_model or None, "usd_h": o.usd_h, "capacity": o.capacity or None,
        } for o in self.rows])


def offers(template=None, *, cpu=None, memory=None, gpu=None, max_usd_h=None, spot=None, limit=DEFAULT_LIMIT):
    """What the Workspace's templates make machines of, cheapest first.

    template: only that template's. cpu, memory and gpu, as run() takes
    them, the least one machine has: cpu 8 or "8"; memory "32Gi" or a number
    of GiB; gpu a model ("A10G") or a count, such as 2 or "2". max_usd_h: the most it costs
    an hour. spot: True only Spot, False only on-demand. limit: how many rows
    (20; at most 200).
    """
    from zenthros.remote.options import hub_client
    from zenthros.targetlist import GIB, _asks

    milli, size = _asks({"cpu": cpu, "memory": memory})
    if isinstance(gpu, str) and gpu.strip().isdigit():
        gpu = int(gpu)
    model, count = (gpu, None) if isinstance(gpu, str) else (None, gpu)
    answer = hub_client().offers(template=template, gpu=model or None, gpus=count or None, cpus=math.ceil(milli / 1000) or None,
                                 memory=size / GIB or None, maxUsdH=max_usd_h, spot=spot, limit=limit)
    return Offers([Offer.from_api(row) for row in answer.get("offers") or []], more=answer.get("more", 0),
                  catalog=answer.get("catalog", ""), generated_at=answer.get("generatedAt", ""))

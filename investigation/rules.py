"""An investigator made of rules: the manual's reasoning, written as code.

It reads only the evidence package, the same one a language model would get, and is the
baseline a model has to beat.
"""

from __future__ import annotations

from investigation.result import CONFIDENCE

INVESTIGATOR = "rules-v1"
DRYER_BAR = 1.0  # MAN-03: a steady pressure of one bar or more
# Times the usual rate. With no alert near, three hours or more in a day at twice the usual rate
# are common (10% of moments checked) and at three times are rare (1%).
LEAK_RATIO = 3.0
LEAK_RAISED = 2.0
LEAK_HOURS = 3  # "lasts for hours"
FULL_LOAD = 0.99
STOP_HOURS = 2  # MAN-06: compressed without a break for more than two hours
BUSY_RATIO = 2.0


def _trailing(hours: list[dict], test) -> int:
    """How many hours in a row, counted back from now, pass the test."""
    n = 0
    for h in reversed(hours):
        if h.get("no_data") or not test(h):
            break
        n += 1
    return n


def _records(package: dict, kind: str, signal: str) -> list[dict]:
    return [r for r in package["records"] if r["kind"] == kind and signal in r["signals"]]


def _known(package: dict, *ids: str) -> list[str]:
    have = {r["id"] for r in package["records"]}
    return [i for i in ids if i in have]


def investigate(package: dict) -> dict:
    sig = {s["signal"]: s for s in package["signals"]}
    load, leak, dryer = sig["load"], sig["leak"], sig["dryer"]
    hours = package["last_24_hours"]["hours"]
    missing = sum(1 for h in hours[1:] if h.get("no_data"))
    causes = []

    # Air through the dryer: pressure where there should be none.
    peak = dryer["highest_since_alert"]
    if peak is not None and peak >= DRYER_BAR / 2:
        clear = peak >= DRYER_BAR
        lasting = _trailing(hours, lambda h: (h["dryer"] or 0) >= DRYER_BAR) >= 2
        causes.append(
            {
                "cause": "air_loss_dryer",
                "confidence": "high" if lasting else "medium" if clear else "low",
                "reason": f"Dryer line reached {peak:.2f} bar while compressing; about 0 is usual."
                + (" It has lasted more than an hour." if lasting else ""),
                "evidence": ["SIG-dryer", "TIMELINE", *_known(package, "MAN-03")],
            }
        )

    # Air after the compressor: pressure falls too fast at rest. At full load there is no rest
    # to measure, so the hours before count as well.
    usual = leak["usual"]
    if usual and usual > 0:
        limit = LEAK_RATIO * usual
        raised = [h["leak"] for h in hours if (h.get("leak") or 0) >= limit]
        now = leak["highest_since_alert"] or 0
        if raised or now >= LEAK_RAISED * usual:
            highest = max([now, *raised])
            lasting = len(raised) >= LEAK_HOURS
            causes.append(
                {
                    "cause": "air_loss_downstream",
                    "confidence": "high" if lasting else "medium" if now >= limit else "low",
                    "reason": f"Pressure at rest fell at up to {highest:.1f} mbar/s, usually "
                    f"{usual:.1f}. Over three times that in {len(raised)} of the last 24 hours.",
                    "evidence": ["SIG-leak", "TIMELINE", *_known(package, "MAN-02")],
                }
            )

    # Busy, with neither sign of lost air.
    busy = load["highest_since_alert"] or 0
    if busy >= BUSY_RATIO * (load["usual"] or 0) and not any(
        c["confidence"] != "low" for c in causes
    ):
        causes.append(
            {
                "cause": "high_demand",
                "confidence": "medium" if not causes else "low",
                "reason": f"Compressing {busy:.0%} of the hour, usually {load['usual'] or 0:.0%}, "
                "with no clear sign of escaping air.",
                "evidence": ["SIG-load", *_known(package, "MAN-04")],
            }
        )

    if not causes:
        causes.append(
            {
                "cause": "insufficient_data",
                "confidence": "low",
                "reason": "No signal stands clearly apart from its usual value.",
                "evidence": ["TIMELINE"],
            }
        )
    # A day with large holes weakens every conclusion by one step.
    if missing > 12:
        for c in causes:
            c["confidence"] = CONFIDENCE[max(CONFIDENCE.index(c["confidence"]) - 1, 0)]
    causes.sort(key=lambda c: -CONFIDENCE.index(c["confidence"]))
    best = causes[0]

    nonstop = _trailing(hours, lambda h: (h["load"] or 0) >= FULL_LOAD)
    if nonstop >= STOP_HOURS:
        urgency, why = "stop", f"It has compressed without a break for {nonstop} hours or more."
        cites = ["TIMELINE", *_known(package, "MAN-06")]
    elif best["cause"].startswith("air_loss") and best["confidence"] != "low":
        signal = dryer if best["cause"] == "air_loss_dryer" else leak
        floor = DRYER_BAR / 2 if signal is dryer else LEAK_RAISED * (usual or 0)
        eased = signal["now"] is not None and signal["now"] < floor
        urgency = "inspect_24h"
        if eased:
            why = (
                "Air was probably escaping. It has eased since, but nothing shows it was repaired."
            )
        elif nonstop:
            why = (
                "Air is probably escaping, and the compressor has not stopped for the last hour. "
                "If this goes on for two hours, take it out of service."
            )
        else:
            why = (
                "Air is probably escaping, but the compressor still keeps up "
                "and stops between runs."
            )
        cites = ["TIMELINE", *_known(package, "MAN-06")]
    else:
        urgency, why = "watch", "Nothing yet points clearly to a fault."
        cites = [f"SIG-{best_signal(package)}"]

    return {
        "causes": causes,
        "urgency": urgency,
        "urgency_reason": {"reason": why, "evidence": cites},
        "checks": _checks(package, best["cause"]),
        "unknowns": _unknowns(package, missing),
    }


def best_signal(package: dict) -> str:
    return package["alert"]["raised_by"][0]


def _checks(package: dict, cause: str) -> list[dict]:
    plan = {
        "air_loss_dryer": ("dryer", "MAN-03", "Listen at the dryer exhaust while it compresses"),
        "air_loss_downstream": ("leak", "MAN-02", "Isolate the reservoirs and watch the gauge"),
        "high_demand": ("load", "MAN-04", "Check the intake filter and ask about unusual demand"),
    }
    if cause not in plan:
        return []
    signal, manual, action = plan[cause]
    out = [{"action": action, "evidence": [manual]}] if _known(package, manual) else []
    for order in _records(package, "work_order", signal):
        out.append({"action": f"Read {order['id']}: {order['title']}", "evidence": [order["id"]]})
    for part in _records(package, "part", signal):
        out.append({"action": f"Have ready: {part['title']}", "evidence": [part["id"]]})
    return out


def _unknowns(package: dict, missing: int) -> list[str]:
    out = []
    if missing:
        out.append(f"Nothing usable was measured in {missing} of the last 24 hours.")
    if package["data_quality"]:
        out.append("The sensor feed was frozen for part of that time.")
    if _known(package, "MAN-06"):
        out.append(
            "Reservoir pressure and oil temperature are not in the evidence, so the manual's "
            "limits for them were not checked."
        )
    if not any(e["similar"] for e in package["earlier_episodes"]):
        out.append("No earlier episode began like this one.")
    if any(r["provenance"] == "synthetic" for r in package["records"]):
        out.append("The manual, work orders and parts are synthetic, so no part is confirmed.")
    return out

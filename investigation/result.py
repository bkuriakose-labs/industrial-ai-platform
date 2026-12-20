"""The answer every investigator gives, and the checks each answer must pass.

The causes are a fixed list, so that different investigators can be compared. The operator's
reports only say "air leak", so which of the two air losses it was can never be verified.
"""

from __future__ import annotations

from evidence.package import citable

CAUSES = {
    "air_loss_dryer": "Compressed air escapes through the dryer while compressing",
    "air_loss_downstream": "Air escapes after the compressor: pipes, drain valve or check valve",
    "high_demand": "Unusual demand, or refilling after a stop",
    "insufficient_data": "Too little was measured to say",
}
CONFIDENCE = ("low", "medium", "high")
URGENCY = {
    "stop": "Take the unit out of service",
    "inspect_24h": "Inspect within 24 hours and watch the trend",
    "watch": "No action yet, look again if it continues",
}

_text = {"type": "string", "minLength": 1}
_ids = {"type": "array", "items": _text, "minItems": 1, "uniqueItems": True}
SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["causes", "urgency", "urgency_reason", "checks", "unknowns"],
    "properties": {
        "causes": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["cause", "confidence", "reason", "evidence"],
                "properties": {
                    "cause": {"enum": list(CAUSES)},
                    "confidence": {"enum": list(CONFIDENCE)},
                    "reason": _text,
                    "evidence": _ids,
                },
            },
        },
        "urgency": {"enum": list(URGENCY)},
        "urgency_reason": {
            "type": "object",
            "additionalProperties": False,
            "required": ["reason", "evidence"],
            "properties": {"reason": _text, "evidence": _ids},
        },
        "checks": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["action", "evidence"],
                "properties": {"action": _text, "evidence": _ids},
            },
        },
        "unknowns": {"type": "array", "items": _text},
    },
}


def problems(package: dict, result: dict) -> list[str]:
    """Why this answer cannot be accepted for this package; empty if it can."""
    import jsonschema

    errors = [e.message for e in jsonschema.Draft202012Validator(SCHEMA).iter_errors(result)]
    if errors:
        return errors
    known = citable(package)
    measured = {package["last_24_hours"]["id"]} | {
        i["id"] for part in ("signals", "data_quality", "earlier_episodes") for i in package[part]
    }
    out = []
    for item in [*result["causes"], result["urgency_reason"], *result["checks"]]:
        out += [
            f"cites {i}, which is not in the package" for i in item["evidence"] if i not in known
        ]
    for c in result["causes"]:
        if not measured & set(c["evidence"]):
            out.append(f"{c['cause']} rests on no measurement")
    names = [c["cause"] for c in result["causes"]]
    if len(names) != len(set(names)):
        out.append("a cause is listed twice")
    order = [CONFIDENCE.index(c["confidence"]) for c in result["causes"]]
    if order != sorted(order, reverse=True):
        out.append("causes are not ranked by confidence")
    return out

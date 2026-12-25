"""An investigator that asks Claude, through the Claude Code command line.

    python -m investigation.claude --dry-run --alert 2020-07-15T07:00   # show what Claude sees
    python -m investigation.claude --alert 2020-07-15T07:00 --alert 2020-06-05T10:00
    python -m investigation.claude --all                                # every alert, at 2 hours

It runs `claude -p` signed in with the user's own Claude plan: no API key, no tools, no
project files, no saved session. Claude gets the same evidence package and answer form as the
rules, and its answer must pass the same checks.

Claude may have read about this public dataset, so the package it sees is blinded: the unit has
no name and every date becomes a time relative to the moment of the investigation. IDs that
contain a date are renamed, and mapped back afterwards.

Every answer is saved under recorded/claude/, so tests, the dashboard and CI never call Claude.
Each call uses part of the plan's usage limits; nothing is sent twice unless --again is given.
"""

from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from evidence.package import build
from evidence.records import ASSET
from investigation.result import CAUSES, CONFIDENCE, SCHEMA, URGENCY, problems
from quality.check import _utc
from storage.timescale.migrate import dsn, migrate

MODEL = "claude-opus-5-5"
EFFORT = "medium"
INVESTIGATOR = f"{MODEL}-recorded"
HOURS = 2  # the moment investigated: two hours after the alert
RECORDED = Path(__file__).resolve().parent.parent / "recorded" / "claude"
UNIT = "unit-A"
BUDGET_USD = 0.50  # per call: a stop if something goes badly wrong, not a price

_MONTH = re.compile(
    r"\b(January|February|March|April|May|June|July|August|September|October|November|"
    r"December)\b"
)
_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?Z?)?")

SYSTEM = f"""You investigate alerts on the air compressor of a metro train, for the engineer who
decides what to do next. You get one evidence package as JSON: three signals compared with
their usual values, the last 24 hours, faults in the data, earlier alerts on this unit and how
they went on, and records (operator reports, manual sections, work orders, parts).

Times are given relative to now, the moment of the investigation ("-3.0 h" is three hours ago).
Nothing after now is in the package. A signal's "now" is its latest reading, taken at
"measured_at", which is earlier than now when data stopped arriving. Each item says whether it
was measured, reported by the operator, or is synthetic: the manual, work orders and parts were
written for this exercise.

Signals, each over the hour before its time:
- load: share of the hour spent compressing. A healthy unit rests most of the time.
- leak: how fast reservoir pressure falls while the compressor rests, in mbar/s. Missing when
  the compressor never rested in that hour.
- dryer: mean pressure in the dryer line while compressing, in bar. About 0 when healthy.

Answer in the required JSON form.
- causes: from this list only, most likely first, ranked by confidence ({", ".join(CONFIDENCE)}):
{chr(10).join(f"  - {k}: {v}" for k, v in CAUSES.items())}
- urgency, one of:
{chr(10).join(f"  - {k}: {v}" for k, v in URGENCY.items())}
- Every reason, check and the urgency must cite the IDs of the package items they rest on,
  exactly as written. Cite nothing that is not in the package. Each cause must cite at least
  one measured item (a signal, TIMELINE, a data fault or an earlier alert).
- Write reasons in one or two plain sentences an engineer can check against the cited items.
- unknowns: what the package cannot tell, that would change the answer.
Judge from the evidence. Do not assume what happened to this unit beyond it."""


class ClaudeFailed(RuntimeError):
    pass


def find_claude() -> str:
    """The Claude Code program: CLAUDE_BIN, then PATH, then the newest VS Code extension."""
    if os.environ.get("CLAUDE_BIN"):
        return os.environ["CLAUDE_BIN"]
    if found := shutil.which("claude"):
        return found
    pattern = str(Path.home() / ".vscode/extensions/anthropic.claude-code-*/resources/*/claude*")
    found = sorted(glob.glob(pattern), key=os.path.getmtime)
    if not found:
        raise ClaudeFailed("Claude Code not found; set CLAUDE_BIN to its path")
    return found[-1]


def _relative(stamp: str, now: datetime) -> str:
    when = datetime.fromisoformat(stamp.replace("Z", "+00:00").replace(" ", "T"))
    when = when if when.tzinfo else when.replace(tzinfo=UTC)
    hours = (when - now).total_seconds() / 3600
    if abs(hours) >= 72:
        return f"{hours / 24:+.0f} days"
    return f"{hours:+.1f} h"


def blind(package: dict) -> tuple[dict, dict[str, str]]:
    """The package as Claude sees it, and how its IDs map back to the real ones."""
    now = datetime.fromisoformat(package["alert"]["as_of"].replace("Z", "+00:00"))
    names: dict[str, str] = {package["alert"]["id"]: "ALERT"}
    for part, prefix in (("earlier_episodes", "EP"), ("data_quality", "DQ")):
        for n, item in enumerate(package[part], 1):
            names[item["id"]] = f"{prefix}-{n}"
    orders = sorted(r["id"] for r in package["records"] if r["kind"] == "work_order")
    names |= {old: f"WO-{n}" for n, old in enumerate(orders, 1)}  # their numbers hint at a year

    def walk(x):
        if isinstance(x, dict):
            return {k: walk(v) for k, v in x.items() if k not in ("asset_id", "detector")}
        if isinstance(x, list):
            return [walk(v) for v in x]
        if isinstance(x, str):
            if x in names:
                return names[x]
            x = x.replace(ASSET, UNIT).replace(package["asset_id"], UNIT)
            x = _STAMP.sub(lambda m: _relative(m.group(), now), x)
            x = re.sub(r"\b(WO-\d+)\b", lambda m: names.get(m.group(1), "a work order"), x)
            return _MONTH.sub("(month withheld)", x)
        return x

    view = walk(package)
    return view, {v: k for k, v in names.items()}


def unblind(result: dict, back: dict[str, str]) -> dict:
    """Claude's answer with the real IDs, in its citations and in its text."""
    short = re.compile(r"\b(?:EP|DQ|WO)-\d{1,2}\b")

    def text(s: str) -> str:
        return short.sub(lambda m: back.get(m.group(), m.group()), s)

    out = json.loads(json.dumps(result))
    for item in [*out.get("causes", []), out.get("urgency_reason", {}), *out.get("checks", [])]:
        if "evidence" in item:
            item["evidence"] = [back.get(i, i) for i in item["evidence"]]
        for key in ("reason", "action"):
            if key in item:
                item[key] = text(item[key])
    out["unknowns"] = [text(u) for u in out.get("unknowns", [])]
    return out


def ask(view: dict, claude: str, note: str = "") -> dict:
    """One call to `claude -p`. Returns its JSON reply, with usage and cost estimate."""
    prompt = "Investigate this alert. Evidence package:\n" + json.dumps(view, indent=1)
    if note:
        prompt += "\n\nYour previous answer was refused: " + note + " Answer again."
    args = [
        claude,
        "-p",
        prompt,
        "--output-format",
        "json",
        "--json-schema",
        json.dumps(SCHEMA),
        "--system-prompt",
        SYSTEM,
        "--model",
        MODEL,
        "--effort",
        EFFORT,
        "--tools",
        "",
        "--no-session-persistence",
        "--setting-sources",
        "",
        "--strict-mcp-config",
        "--disable-slash-commands",
        "--max-budget-usd",
        str(BUDGET_USD),
    ]
    run = subprocess.run(
        args,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=600,
        cwd=Path.home(),  # away from any project's CLAUDE.md
        env={k: v for k, v in os.environ.items() if k != "ANTHROPIC_API_KEY"},  # plan login only
    )
    try:
        reply = json.loads(run.stdout)
    except json.JSONDecodeError:
        raise ClaudeFailed(f"exit {run.returncode}: {(run.stderr or run.stdout)[:300]}") from None
    if reply.get("is_error") or "structured_output" not in reply:
        raise ClaudeFailed(f"no usable answer: {str(reply.get('result'))[:300]}")
    return reply


def path_for(alert: datetime, hours: int) -> Path:
    return RECORDED / f"ALERT-{alert.astimezone(UTC):%Y%m%d-%H%M}-{hours}h.json"


def investigate(conn, asset: str, alert: datetime, hours: int, claude: str) -> dict:
    """Ask Claude about one alert, check the answer, and return the record to save."""
    package = build(conn, asset, alert, alert + timedelta(hours=hours))
    view, back = blind(package)
    replies, note = [], ""
    for _ in range(2):  # one retry, told what was wrong
        reply = ask(view, claude, note)
        replies.append(reply)
        result = unblind(reply["structured_output"], back)
        wrong = problems(package, result)
        if not wrong:
            break
        note = "; ".join(wrong)
    return {
        "investigator": INVESTIGATOR,
        "model": MODEL,
        "effort": EFFORT,
        "alert": package["alert"]["id"],
        "as_of": package["alert"]["as_of"],
        "recorded_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "claude_code": subprocess.run(
            [claude, "--version"], capture_output=True, text=True
        ).stdout.strip(),
        "prompt_sha256": hashlib.sha256(
            (SYSTEM + json.dumps(view, sort_keys=True)).encode()
        ).hexdigest(),
        "attempts": len(replies),
        "accepted": not wrong,
        "problems": wrong,
        "usage": [r.get("usage", {}) for r in replies],
        "estimated_api_cost_usd": round(sum(r.get("total_cost_usd") or 0 for r in replies), 4),
        "duration_s": round(sum(r.get("duration_ms") or 0 for r in replies) / 1000, 1),
        "result": result,
    }


def store(conn, asset: str, alert: datetime, hours: int, saved: dict) -> None:
    from investigation.run import record

    if saved["accepted"]:
        record(conn, asset, alert, alert + timedelta(hours=hours), saved["result"], INVESTIGATOR)


def compare(conn, asset: str, hours: int) -> str:
    """Rules and Claude side by side, with what the reports say (hindsight)."""
    from evidence.package import outcome
    from investigation.rules import investigate as rules

    out = [
        "alert             lasted  rules        claude       rules' cause         claude's cause"
    ]
    for start, end in conn.execute(
        "SELECT starts, ends FROM detection.alerts WHERE asset_id = %s ORDER BY starts", (asset,)
    ):
        target = path_for(start, hours)
        if not target.exists():
            continue
        c = json.loads(target.read_text(encoding="utf-8"))["result"]
        package = build(conn, asset, start, start + timedelta(hours=hours))
        r = rules(package)
        late = datetime.max.replace(tzinfo=UTC)
        happened = outcome(asset, start.timestamp(), end.timestamp(), late)
        out.append(
            f"{start.astimezone(UTC):%Y-%m-%d %H:%M}  {(end - start).total_seconds() / 3600:5.1f}  "
            f"{r['urgency']:12} {c['urgency']:12} {r['causes'][0]['cause']:20} "
            f"{c['causes'][0]['cause']:20}"
            + (f" <- {happened}" if happened.startswith("failure") else "")
        )
    return "\n".join(out) + "\n"


def main(argv: list[str] | None = None) -> int:
    import psycopg

    p = argparse.ArgumentParser(
        prog="python -m investigation.claude", description=__doc__.split("\n")[0]
    )
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset", default=ASSET)
    what = p.add_mutually_exclusive_group(required="--compare" not in (argv or sys.argv))
    what.add_argument("--alert", type=_utc, action="append", help="when the alert fired, UTC")
    what.add_argument("--all", action="store_true", help="every stored alert")
    p.add_argument("--hours", type=int, default=HOURS, help="investigate this long after")
    p.add_argument("--dry-run", action="store_true", help="print what Claude would see")
    p.add_argument("--again", action="store_true", help="ask again even if recorded")
    p.add_argument("--compare", action="store_true", help="print rules and Claude side by side")
    a = p.parse_args(argv)

    migrate(a.dsn)
    with psycopg.connect(a.dsn, autocommit=True) as conn:
        alerts = a.alert or [
            r[0]
            for r in conn.execute(
                "SELECT starts FROM detection.alerts WHERE asset_id = %s ORDER BY starts",
                (a.asset,),
            )
        ]
        if a.compare:
            sys.stdout.write(compare(conn, a.asset, a.hours))
            return 0
        if a.dry_run:
            for t in alerts:
                view, _ = blind(build(conn, a.asset, t, t + timedelta(hours=a.hours)))
                print(SYSTEM, "\n\n", json.dumps(view, indent=1), sep="")
            return 0
        claude = find_claude()
        RECORDED.mkdir(parents=True, exist_ok=True)
        tokens = cost = 0.0
        for t in alerts:
            target = path_for(t, a.hours)
            if target.exists() and not a.again:
                saved = json.loads(target.read_text(encoding="utf-8"))
                print(f"{saved['alert']}: already recorded")
            else:
                try:
                    saved = investigate(conn, a.asset, t, a.hours, claude)
                except (ClaudeFailed, subprocess.TimeoutExpired) as e:
                    print(f"{t:%Y-%m-%d %H:%M}: {e}", file=sys.stderr)
                    return 1
                target.write_text(
                    json.dumps(saved, indent=1) + "\n", encoding="utf-8", newline="\n"
                )
                for u in saved["usage"]:
                    tokens += sum(
                        u.get(k, 0)
                        for k in (
                            "input_tokens",
                            "cache_creation_input_tokens",
                            "cache_read_input_tokens",
                            "output_tokens",
                        )
                    )
                cost += saved["estimated_api_cost_usd"]
            store(conn, a.asset, t, a.hours, saved)
            r = saved["result"]
            print(
                f"{saved['alert']} +{a.hours} h: {r['urgency']}, {r['causes'][0]['cause']} "
                f"({r['causes'][0]['confidence']})"
                + ("" if saved["accepted"] else f"  REFUSED: {'; '.join(saved['problems'])}")
            )
        print(f"this run: {tokens:,.0f} tokens, about US${cost:.2f} at API prices (not charged)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from ingestion.replay import (
    Reading,
    SourceError,
    StdoutSink,
    between,
    main,
    read_csv,
    replay,
)

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = ROOT / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
SCHEMA = json.loads(
    (ROOT / "ingestion" / "schemas" / "telemetry.v1.schema.json").read_text(encoding="utf-8")
)
HEADER = (
    ",timestamp,TP2,TP3,H1,DV_pressure,Reservoirs,Oil_temperature,Motor_current,COMP,"
    "DV_eletric,Towers,MPG,LPS,Pressure_switch,Oil_level,Caudal_impulses\n"
)


def row(index: int, ts: str, comp: str = "1.0") -> str:
    analog = "-0.0120000000000004,9.358,9.34,-0.024,9.358,53.6,0.04"
    return f"{index},{ts},{analog},{comp},0.0,1.0,1.0,0.0,1.0,1.0,1.0\n"


def write(tmp_path, *rows: str) -> Path:
    p = tmp_path / "m.csv"
    p.write_text(HEADER + "".join(rows), encoding="utf-8")
    return p


class FakeClock:
    """Time that only moves when the code under test sleeps."""

    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class ListSink:
    def __init__(self, clock: FakeClock | None = None) -> None:
        self.records: list[dict] = []
        self.at: list[float] = []
        self._clock = clock

    def publish(self, record: dict) -> None:
        self.records.append(record)
        if self._clock:
            self.at.append(self._clock.now)

    def close(self) -> None:
        pass


def readings(*offsets: float) -> list[Reading]:
    t0 = datetime(2020, 4, 18, tzinfo=UTC)
    return [Reading(t0 + timedelta(seconds=s), {"s": s}) for s in offsets]


def test_every_sample_reading_meets_the_contract():
    validator = Draft202012Validator(SCHEMA, format_checker=Draft202012Validator.FORMAT_CHECKER)
    records = [r.record for r in read_csv(SAMPLE)]
    assert len(records) == 1270
    for record in records:
        validator.validate(record)
    assert records[0]["event_time"] == "2020-04-17T22:00:00Z"


def test_values_are_kept_exactly_and_digital_signals_become_integers(tmp_path):
    (r,) = read_csv(write(tmp_path, row(7, "2020-02-01 00:00:00")))
    assert r.record["tp2"] == -0.0120000000000004  # recorded value, not rounded
    assert r.record["comp"] == 1 and isinstance(r.record["comp"], int)
    assert r.record["dv_electric"] == 0  # renamed from the source's DV_eletric
    assert r.record["source_row"] == 7


def test_a_digital_signal_that_is_not_0_or_1_is_rejected(tmp_path):
    with pytest.raises(SourceError, match="row 3: COMP is 0.5"):
        list(read_csv(write(tmp_path, row(3, "2020-02-01 00:00:00", comp="0.5"))))


def test_time_going_backwards_is_rejected(tmp_path):
    path = write(tmp_path, row(0, "2020-02-01 00:00:10"), row(10, "2020-02-01 00:00:00"))
    with pytest.raises(SourceError, match="time goes backwards"):
        list(read_csv(path))


def test_missing_columns_are_reported(tmp_path):
    p = tmp_path / "bad.csv"
    p.write_text(",timestamp,TP2\n0,2020-02-01 00:00:00,1.0\n", encoding="utf-8")
    with pytest.raises(SourceError, match="missing columns"):
        list(read_csv(p))


def test_between_keeps_start_and_stops_before_end():
    t0 = datetime(2020, 4, 18, tzinfo=UTC)
    kept = between(readings(0, 10, 20, 30), t0 + timedelta(seconds=10), t0 + timedelta(seconds=30))
    assert [r.record["s"] for r in kept] == [10, 20]


def test_pacing_follows_data_time_divided_by_speed():
    clock = FakeClock()
    sink = ListSink(clock)
    replay(readings(0, 10, 20), sink, speed=10, clock=clock, sleep=clock.sleep)
    assert [t - 100.0 for t in sink.at] == pytest.approx([0.0, 1.0, 2.0])


def test_gaps_are_replayed_as_silence_unless_shortened():
    clock = FakeClock()
    sink = ListSink(clock)
    replay(readings(0, 10, 3610), sink, speed=10, clock=clock, sleep=clock.sleep)
    assert sink.at[-1] - 100.0 == pytest.approx(361.0)  # the hour-long gap is kept

    clock = FakeClock()
    sink = ListSink(clock)
    stats = replay(
        readings(0, 10, 3610), sink, speed=10, max_gap=60, clock=clock, sleep=clock.sleep
    )
    assert sink.at[-1] - 100.0 == pytest.approx(7.0)  # 10 s, then the gap capped at 60 s
    assert stats.shortened_gaps == 1


def test_speed_zero_never_sleeps_and_limit_stops_early():
    clock = FakeClock()
    sink = ListSink()
    stats = replay(readings(0, 10, 20, 30), sink, speed=0, limit=2, clock=clock, sleep=clock.sleep)
    assert clock.sleeps == [] and stats.published == 2


def test_stdout_sink_writes_one_json_object_per_line():
    out = io.StringIO()
    sink = StdoutSink(out)
    sink.publish({"a": 1})
    sink.publish({"b": 2})
    assert [json.loads(line) for line in out.getvalue().splitlines()] == [{"a": 1}, {"b": 2}]


def test_cli_replays_a_window_to_stdout(capsys):
    code = main(
        [
            *("--csv", str(SAMPLE), "--sink", "stdout", "--speed", "0"),
            *("--start", "2020-04-17T23:59:00", "--end", "2020-04-18T00:01:00"),
        ]
    )
    assert code == 0
    lines = capsys.readouterr().out.splitlines()
    times = [json.loads(line)["event_time"] for line in lines]
    assert times[0] >= "2020-04-17T23:59:00Z" and times[-1] < "2020-04-18T00:01:00Z"
    assert len(lines) == len(set(times))

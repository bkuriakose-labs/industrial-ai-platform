from datetime import UTC, date, datetime, timedelta

from quality.values import Day, Finding, ValueReport, drift_findings, parse, render, status_shifts

START = date(2020, 3, 1)


def day(i: int, **kw) -> Day:
    d = START + timedelta(days=i)
    t0 = datetime(d.year, d.month, d.day, tzinfo=UTC)
    base = dict(
        day=d,
        first=t0,
        last=t0 + timedelta(hours=23, minutes=59),
        readings=8000,
        rest_readings=5000,
        tp2_rest=-0.012,
        pair=0.0,
        status={"oil_level": 1.0, "caudal_impulses": 1.0},
    )
    return Day(**(base | kw))


def test_steady_sensors_give_no_findings():
    days = [day(i) for i in range(40)]
    assert drift_findings(days) == [] and status_shifts(days) == []


def test_a_zero_offset_over_consecutive_days_is_one_finding():
    days = [day(i) for i in range(10)]
    days[4] = day(4, tp2_rest=0.15)
    days[5] = day(5, tp2_rest=-0.30)
    days[8] = day(8, tp2_rest=0.12)
    found = drift_findings(days)
    assert [(f.check, f.severity, f.start[:10], f.end[:10]) for f in found] == [
        ("tp2_zero", "fail", "2020-03-05", "2020-03-06"),
        ("tp2_zero", "fail", "2020-03-09", "2020-03-09"),
    ]
    assert found[0].readings == 16000 and "-0.300 bar" in found[0].detail


def test_a_day_with_little_rest_is_not_judged_on_its_zero():
    assert drift_findings([day(0, tp2_rest=0.5, rest_readings=99)]) == []


def test_tp3_and_reservoirs_drifting_apart_fails():
    [f] = drift_findings([day(0), day(1, pair=-0.08)])
    assert (f.check, f.signal, f.start[:10]) == ("tp3_vs_reservoirs", "", "2020-03-02")


def test_a_dead_status_sensor_warns_once_and_its_recovery_does_not():
    days = [day(i) for i in range(30)]
    for i in range(12, 22):  # ten days of an oil-level sensor that never switches on
        days[i] = day(i, status={"oil_level": 0.0, "caudal_impulses": 1.0})
    [f] = status_shifts(days)
    assert (f.check, f.severity, f.signal) == ("status_shift", "warn", "oil_level")
    assert (f.start[:10], f.end[:10]) == ("2020-03-13", "2020-03-22")
    assert f.detail == "oil_level on 0% of the time, usually 100%"


def test_a_slow_change_is_accepted():
    days = [day(i, status={"oil_level": 1 - i / 60, "caudal_impulses": 1.0}) for i in range(60)]
    assert status_shifts(days) == []


def test_days_before_the_window_are_only_the_reference():
    days = [day(i) for i in range(30)]
    days[10] = day(10, status={"oil_level": 0.0, "caudal_impulses": 1.0})
    days[25] = day(25, status={"oil_level": 0.0, "caudal_impulses": 1.0})
    found = status_shifts(days, since=START + timedelta(days=20))
    assert [f.start[:10] for f in found] == ["2020-03-26"]


def test_thin_days_and_a_short_history_are_not_judged():
    days = [day(i) for i in range(5)] + [day(5, status={"oil_level": 0.0, "caudal_impulses": 1})]
    assert status_shifts(days) == []  # fewer than 7 reference days
    days = [day(i) for i in range(10)] + [
        day(10, readings=400, status={"oil_level": 0.0, "caudal_impulses": 1})
    ]
    assert status_shifts(days) == []


def finding(check="frozen", severity="fail", readings=100) -> Finding:
    return Finding(
        check,
        severity,
        "",
        "2020-04-17T22:00:00Z",
        "2020-04-18T00:18:07Z",
        readings,
        "all analogue signals unchanged for 100 readings (2.3 h)",
    )


def test_warnings_alone_pass_and_failures_fail():
    r = ValueReport("a", 1000, "2020-04-17T22:00:00Z", "2020-04-18T02:00:00Z")
    r.findings = [finding("status_shift", "warn")]
    assert r.ok and render([r]).startswith("a: PASS (1 warning)")
    r.findings.append(finding())
    text = render([r])
    assert not r.ok and text.startswith("a: FAIL (1 warning)")
    assert "  frozen: FAIL 1 stretch, 100 readings" in text
    assert "    2020-04-17T22:00:00Z to 2020-04-18T00:18:07Z: all analogue" in text
    assert "  range: ok, values within physical limits" in text


def test_an_empty_window_says_so():
    assert render([]) == "no readings in this window\n"


def test_recording_is_opt_in():
    a = parse([])
    assert (a.record, a.json, a.since) == (False, False, None)

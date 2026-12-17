from quality.check import AssetReport, Hole, _utc, parse, render


def report(**kw) -> AssetReport:
    base = dict(
        asset_id="a",
        stored=98,
        first_row=0,
        last_row=990,
        first_time="2020-01-01T00:00:00Z",
        last_time="2020-01-01T00:16:30Z",
        expected=100,
        missing=0,
        holes=0,
    )
    return AssetReport(**(base | kw))


def test_a_report_with_a_hole_says_where_it_is():
    r = report(
        missing=2,
        holes=1,
        largest_holes=[Hole(300, 310, 2, "2020-01-01T00:04:50Z", "2020-01-01T00:05:20Z")],
        failures=["2 readings missing in 1 hole"],
    )
    text = render([r])
    assert text.startswith("a: FAIL")
    assert (
        "rows 300..310: 2 readings, between 2020-01-01T00:04:50Z and 2020-01-01T00:05:20Z" in text
    )


def test_a_clean_report_passes():
    r = report(stored=100)
    assert r.ok and render([r]).startswith("a: PASS") and "missing: none" in render([r])


def test_an_empty_window_says_so():
    assert render([]) == "no readings in this window\n"


def test_times_without_a_zone_are_utc():
    assert _utc("2020-04-18T00:00").isoformat() == "2020-04-18T00:00:00+00:00"
    assert _utc("2020-04-18T02:00+02:00").utcoffset().total_seconds() == 7200


def test_defaults_match_the_source():
    a = parse([])
    assert (a.step, a.source_gap, a.max_age, a.expect) == (10, 60.0, None, None)

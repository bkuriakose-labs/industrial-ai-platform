import json
import re

import numpy as np

from dashboard.build import PAGE, render, series
from detection.features import Signals


def test_text_in_the_data_cannot_end_the_script():
    data = {"title": "</script><script>alert(1)</script>"}
    page = render(data)
    inside = re.search(r'id="data">(.*?)</script>', page, re.S).group(1)
    assert json.loads(inside) == data
    assert page.count("<script") == PAGE.read_text(encoding="utf-8").count("<script")


def test_the_page_loads_nothing_and_never_writes_markup():
    page = PAGE.read_text(encoding="utf-8")
    assert "default-src 'none'" in page
    assert not re.search(r'src="|<link[^>]*href="(?!data:)|@import|url\(', page)
    assert "innerHTML" not in page and "insertAdjacentHTML" not in page


def test_series_keep_holes_as_holes():
    start = 86_400.0 * 10
    s = Signals(np.array([start, start + 1200]), np.array([[0.5, np.nan, 0.0], [1.0, 2.0, 1.5]]))
    out = series(s, start)
    middle = len(out["load"]) // 2
    assert len(out["load"]) == 289
    assert out["load"][middle : middle + 3] == [0.5, None, 1.0]
    assert out["leak"][middle] is None and out["dryer"][middle + 2] == 1.5


def test_only_the_hosted_copy_lets_the_visit_counter_run():
    assert "cloudflareinsights" not in render({})
    hosted = render({}, visit_counter=True)
    assert "script-src 'unsafe-inline' https://static.cloudflareinsights.com;" in hosted
    assert "default-src 'none'" in hosted

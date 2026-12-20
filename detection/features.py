"""Three signals that describe how hard the compressor has to work, every 10 minutes.

- load: share of the last hour spent compressing. A healthy unit rests most of the time; one
  that cannot keep up runs without a break.
- leak: how fast reservoir pressure falls while the compressor is not compressing, in mbar/s.
  It is the air the train uses plus the air that escapes.
- dryer: mean DV pressure while compressing, in bar. It is about 0 on a healthy unit.

Each value covers the hour that ends at its timestamp, so it uses nothing from the future.
TimescaleDB adds the readings up in 10-minute buckets; frozen stretches are left out.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

SIGNALS = ("load", "leak", "dryer")
UNITS = {"load": "share of the hour", "leak": "mbar/s", "dryer": "bar"}
BUCKET = 600  # seconds
WINDOW = 6  # buckets: one hour
MIN_READINGS = 180  # of about 360 in an hour
MIN_REST_SECONDS = 600
MIN_LOADED_READINGS = 6  # one minute

# Columns: bucket start, readings, loaded readings, sum of DV pressure under load,
# pressure lost at rest (bar), seconds at rest.
BUCKETS_SQL = """
WITH live AS (
    SELECT event_time, dv_electric, dv_pressure, reservoirs,
           lag(dv_electric) OVER w AS before_dv,
           lag(reservoirs) OVER w AS before_reservoirs,
           extract(epoch FROM event_time - lag(event_time) OVER w)::float8 AS dt
    FROM telemetry.readings r
    WHERE asset_id = %(asset)s AND NOT EXISTS (
        SELECT 1 FROM quality.suspect_intervals s
        WHERE s.check_name = 'frozen' AND s.asset_id = r.asset_id
          AND r.event_time BETWEEN s.starts AND s.ends)
    WINDOW w AS (ORDER BY source_row)
), x AS (
    -- at rest: not compressing at this reading or the one before, and no gap between them
    SELECT *, (dv_electric = 0 AND before_dv = 0 AND dt < 20) AS rest FROM live
)
SELECT extract(epoch FROM time_bucket('10 minutes', event_time))::bigint,
       count(*),
       sum(dv_electric),
       coalesce(sum(dv_pressure) FILTER (WHERE dv_electric = 1), 0),
       coalesce(sum(before_reservoirs - reservoirs) FILTER (WHERE rest), 0),
       coalesce(sum(dt) FILTER (WHERE rest), 0)
FROM x GROUP BY 1 ORDER BY 1"""


@dataclass
class Signals:
    time: np.ndarray  # end of the hour each row covers, seconds since 1970 UTC
    values: np.ndarray  # one column per signal; NaN where the hour cannot tell


def read_buckets(conn, asset: str) -> np.ndarray:
    rows = conn.execute(BUCKETS_SQL, {"asset": asset}).fetchall()
    return np.array(rows, dtype=float).reshape(-1, 6)


def hourly(buckets: np.ndarray) -> Signals:
    """Turn 10-minute sums into signals over the trailing hour, one row per bucket."""
    if not len(buckets):
        return Signals(np.empty(0), np.empty((0, len(SIGNALS))))
    first = buckets[0, 0]
    place = ((buckets[:, 0] - first) / BUCKET).astype(int)
    grid = np.zeros((place[-1] + 1, 5))  # missing buckets stay at zero
    grid[place] = buckets[:, 1:]
    total = np.vstack([np.zeros(5), np.cumsum(grid, axis=0)])
    end = np.arange(1, len(total))
    n, loaded, dv, lost, rest = (total[end] - total[np.maximum(end - WINDOW, 0)]).T

    nan = np.full(len(end), np.nan)
    load = np.divide(loaded, n, out=nan.copy(), where=n >= MIN_READINGS)
    leak = np.divide(1000 * lost, rest, out=nan.copy(), where=rest >= MIN_REST_SECONDS)
    dryer = np.divide(dv, loaded, out=nan.copy(), where=loaded >= MIN_LOADED_READINGS)
    enough = n >= MIN_READINGS
    values = np.column_stack([load, leak, dryer])[enough]
    return Signals((first + end * BUCKET)[enough], values)

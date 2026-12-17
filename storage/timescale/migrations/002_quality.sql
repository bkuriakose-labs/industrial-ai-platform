-- Stretches of readings that the value checks (python -m quality.values) found suspect: frozen
-- feeds, values outside physical limits, sensors drifting from their usual zero or from their
-- twin. Anomaly detection and its scoring leave these out, so a broken feed is never counted as
-- a warning of a failure.
CREATE SCHEMA IF NOT EXISTS quality;

CREATE TABLE quality.suspect_intervals (
    asset_id    text        NOT NULL,
    check_name  text        NOT NULL,
    signal      text        NOT NULL,   -- '' when the finding covers every analogue signal
    starts      timestamptz NOT NULL,
    ends        timestamptz NOT NULL,
    readings    integer     NOT NULL,
    severity    text        NOT NULL CHECK (severity IN ('fail', 'warn')),
    detail      text        NOT NULL,
    found_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, check_name, signal, starts),
    CHECK (ends >= starts)
);

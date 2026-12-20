-- Alerts raised by the anomaly detector (python -m detection.run), one row per episode.
CREATE SCHEMA IF NOT EXISTS detection;

CREATE TABLE detection.alerts (
    asset_id      text        NOT NULL,
    detector      text        NOT NULL,   -- name and version of the method
    starts        timestamptz NOT NULL,   -- when the alarm would have fired
    ends          timestamptz NOT NULL,   -- last moment it was still raised
    first_signal  text        NOT NULL,
    -- per signal: when it fired, its peak, what was usual, its score and threshold
    evidence      jsonb       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, detector, starts),
    CHECK (ends >= starts)
);

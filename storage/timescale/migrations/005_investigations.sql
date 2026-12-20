-- What an investigator concluded about an alert, from the evidence known at `as_of`.
CREATE SCHEMA IF NOT EXISTS investigation;

CREATE TABLE investigation.results (
    asset_id      text        NOT NULL,
    alert_starts  timestamptz NOT NULL,
    as_of         timestamptz NOT NULL,
    investigator  text        NOT NULL,   -- name and version
    result        jsonb       NOT NULL,   -- see investigation/result.py
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, alert_starts, as_of, investigator),
    CHECK (as_of >= alert_starts)
);

-- Written records an investigation can cite: the operator's failure reports (real) and the
-- manual, work orders and parts list (synthetic). Loaded by python -m evidence.records.
CREATE SCHEMA IF NOT EXISTS evidence;

CREATE TABLE evidence.records (
    record_id   text        PRIMARY KEY,
    kind        text        NOT NULL
                CHECK (kind IN ('operator_report', 'manual', 'work_order', 'part')),
    provenance  text        NOT NULL CHECK (provenance IN ('reported', 'synthetic')),
    asset_id    text,                    -- NULL: applies to every unit of this type
    known_from  timestamptz,             -- NULL: always known; otherwise hidden before this
    title       text        NOT NULL,
    body        text        NOT NULL,
    signals     text[]      NOT NULL DEFAULT '{}',  -- detector signals it helps to explain
    search      tsvector    GENERATED ALWAYS AS (
        setweight(to_tsvector('english', title), 'A') || to_tsvector('english', body)) STORED,
    -- only the operator's reports are real
    CHECK ((kind = 'operator_report') = (provenance = 'reported'))
);

CREATE INDEX records_search ON evidence.records USING gin (search);

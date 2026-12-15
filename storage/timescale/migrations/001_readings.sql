-- Compressor readings, one row per reading, as described by telemetry.v1.schema.json.
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE SCHEMA IF NOT EXISTS telemetry;

CREATE TABLE telemetry.readings (
    asset_id         text             NOT NULL,
    event_time       timestamptz      NOT NULL,
    source_row       bigint           NOT NULL,
    schema_version   smallint         NOT NULL,
    -- analogue signals, exactly as recorded
    tp2              double precision NOT NULL,
    tp3              double precision NOT NULL,
    h1               double precision NOT NULL,
    dv_pressure      double precision NOT NULL,
    reservoirs       double precision NOT NULL,
    oil_temperature  double precision NOT NULL,
    motor_current    double precision NOT NULL,
    -- digital signals, 0 or 1
    comp             smallint NOT NULL CHECK (comp IN (0, 1)),
    dv_electric      smallint NOT NULL CHECK (dv_electric IN (0, 1)),
    towers           smallint NOT NULL CHECK (towers IN (0, 1)),
    mpg              smallint NOT NULL CHECK (mpg IN (0, 1)),
    lps              smallint NOT NULL CHECK (lps IN (0, 1)),
    pressure_switch  smallint NOT NULL CHECK (pressure_switch IN (0, 1)),
    oil_level        smallint NOT NULL CHECK (oil_level IN (0, 1)),
    caudal_impulses  smallint NOT NULL CHECK (caudal_impulses IN (0, 1)),
    -- lineage: the Kafka message this row came from, and when it was stored
    kafka_partition  integer          NOT NULL,
    kafka_offset     bigint           NOT NULL,
    ingested_at      timestamptz      NOT NULL DEFAULT now(),
    -- A reading delivered twice is stored once. Timescale needs the time column in every
    -- unique key; source_row alone already identifies the reading.
    PRIMARY KEY (asset_id, event_time, source_row)
);

-- Seven-day chunks: about 60,000 rows each for one asset at one reading every 10 seconds.
SELECT create_hypertable('telemetry.readings', by_range('event_time', INTERVAL '7 days'));

-- Messages on the readings topic that do not match the contract (written by something other
-- than the bridge). Kept, not dropped, so they can be inspected.
CREATE TABLE telemetry.rejected_messages (
    kafka_topic      text        NOT NULL,
    kafka_partition  integer     NOT NULL,
    kafka_offset     bigint      NOT NULL,
    payload          bytea       NOT NULL,
    error            text        NOT NULL,
    rejected_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

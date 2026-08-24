\set ON_ERROR_STOP on

CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS curated;
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS metadata.pipeline_batch (
    batch_id uuid PRIMARY KEY,
    source_url text NOT NULL,
    source_filename text NOT NULL,
    source_checksum char(64) NOT NULL UNIQUE,
    source_bytes bigint NOT NULL CHECK (source_bytes > 0),
    expected_rows bigint NOT NULL CHECK (expected_rows > 0),
    ingested_rows bigint,
    status text NOT NULL CHECK (status IN ('loading', 'complete', 'failed')),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    error_message text
);

CREATE TABLE IF NOT EXISTS metadata.processing_run (
    run_id uuid PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    parent_run_id uuid REFERENCES metadata.processing_run(run_id),
    stage text NOT NULL CHECK (stage IN ('transform', 'deliver')),
    version text NOT NULL,
    status text NOT NULL CHECK (status IN ('running', 'complete', 'failed')),
    input_rows bigint,
    output_rows bigint,
    details jsonb NOT NULL DEFAULT '{}'::jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    error_message text
);

CREATE INDEX IF NOT EXISTS processing_run_latest_idx
    ON metadata.processing_run (stage, status, completed_at DESC);

CREATE TABLE IF NOT EXISTS raw.household_power (
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    source_row bigint NOT NULL,
    date_text text NOT NULL,
    time_text text NOT NULL,
    global_active_power_text text,
    global_reactive_power_text text,
    voltage_text text,
    global_intensity_text text,
    sub_metering_1_text text,
    sub_metering_2_text text,
    sub_metering_3_text text,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, source_row)
);

CREATE INDEX IF NOT EXISTS raw_household_power_source_row_idx
    ON raw.household_power (source_row);

CREATE TABLE IF NOT EXISTS curated.household_power (
    transform_run_id uuid NOT NULL REFERENCES metadata.processing_run(run_id),
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    source_row bigint NOT NULL,
    event_ts timestamp NOT NULL,
    global_active_power_kw double precision,
    global_reactive_power_kw double precision,
    voltage_v double precision,
    global_intensity_a double precision,
    sub_metering_1_wh double precision,
    sub_metering_2_wh double precision,
    sub_metering_3_wh double precision,
    unmetered_energy_wh double precision,
    estimated_energy_kwh double precision,
    has_missing_measurement boolean NOT NULL,
    processed_at timestamp NOT NULL,
    PRIMARY KEY (transform_run_id, source_row)
);

CREATE INDEX IF NOT EXISTS curated_household_power_event_idx
    ON curated.household_power (transform_run_id, event_ts);

CREATE TABLE IF NOT EXISTS quality.quarantine (
    transform_run_id uuid NOT NULL REFERENCES metadata.processing_run(run_id),
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    source_row bigint NOT NULL,
    reason text NOT NULL,
    raw_record text NOT NULL,
    quarantined_at timestamp NOT NULL,
    PRIMARY KEY (transform_run_id, source_row)
);

CREATE TABLE IF NOT EXISTS mart.hourly_energy (
    transform_run_id uuid NOT NULL REFERENCES metadata.processing_run(run_id),
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    event_hour timestamp NOT NULL,
    estimated_energy_kwh double precision,
    avg_active_power_kw double precision,
    max_active_power_kw double precision,
    avg_voltage_v double precision,
    avg_intensity_a double precision,
    records_total bigint NOT NULL,
    records_complete bigint NOT NULL,
    PRIMARY KEY (transform_run_id, event_hour)
);

CREATE TABLE IF NOT EXISTS mart.daily_energy (
    transform_run_id uuid NOT NULL REFERENCES metadata.processing_run(run_id),
    batch_id uuid NOT NULL REFERENCES metadata.pipeline_batch(batch_id),
    event_date date NOT NULL,
    estimated_energy_kwh double precision,
    avg_active_power_kw double precision,
    peak_active_power_kw double precision,
    avg_voltage_v double precision,
    avg_intensity_a double precision,
    records_total bigint NOT NULL,
    records_complete bigint NOT NULL,
    PRIMARY KEY (transform_run_id, event_date)
);

GRANT CONNECT ON DATABASE energy TO energy_pipeline;
GRANT USAGE ON SCHEMA metadata, raw, curated, quality, mart TO energy_pipeline;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata, raw, curated, quality, mart TO energy_pipeline;
ALTER DEFAULT PRIVILEGES IN SCHEMA metadata, raw, curated, quality, mart
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO energy_pipeline;

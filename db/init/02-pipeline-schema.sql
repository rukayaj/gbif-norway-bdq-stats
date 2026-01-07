\connect pipeline;

CREATE TABLE IF NOT EXISTS ingest.ingest_run (
    id BIGSERIAL PRIMARY KEY,
    dataset_key UUID NOT NULL,
    dataset_label TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ingest_date DATE NOT NULL,
    raw_object_key TEXT NOT NULL,
    raw_checksum TEXT NOT NULL,
    valid_count INTEGER DEFAULT 0,
    invalid_count INTEGER DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (dataset_key, run_id)
);

CREATE TABLE IF NOT EXISTS ingest.occurrence_valid (
    occurrence_id BIGSERIAL PRIMARY KEY,
    gbif_id TEXT,
    dataset_key UUID,
    scientific_name TEXT,
    country_code VARCHAR(4),
    basis_of_record TEXT,
    decimal_latitude DOUBLE PRECISION,
    decimal_longitude DOUBLE PRECISION,
    event_date DATE,
    event_year INTEGER,
    lat_bucket INTEGER,
    lon_bucket INTEGER,
    taxon_key_hash TEXT,
    run_id TEXT,
    ingest_run_id BIGINT REFERENCES ingest.ingest_run (id)
);

CREATE INDEX IF NOT EXISTS idx_occurrence_dataset_year
    ON ingest.occurrence_valid (dataset_key, event_year);

CREATE INDEX IF NOT EXISTS idx_occurrence_country_basis
    ON ingest.occurrence_valid (country_code, basis_of_record);

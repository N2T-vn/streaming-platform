PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS farms (
    farm_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    as_of TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plots (
    block_id TEXT PRIMARY KEY,
    farm_id TEXT NOT NULL REFERENCES farms(farm_id),
    name TEXT NOT NULL,
    node_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN ('normal', 'watch', 'risk', 'missing'))
);

CREATE TABLE IF NOT EXISTS readings (
    block_id TEXT NOT NULL REFERENCES plots(block_id),
    measured_at TEXT NOT NULL,
    moisture REAL CHECK (moisture BETWEEN 0 AND 100),
    temperature REAL,
    PRIMARY KEY (block_id, measured_at)
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id INTEGER PRIMARY KEY,
    block_id TEXT NOT NULL REFERENCES plots(block_id),
    title TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('warning', 'critical')),
    detected_at TEXT NOT NULL,
    message TEXT NOT NULL,
    seen_at TEXT,
    UNIQUE (block_id, detected_at, title)
);

CREATE INDEX IF NOT EXISTS alerts_by_plot ON alerts (block_id, detected_at);

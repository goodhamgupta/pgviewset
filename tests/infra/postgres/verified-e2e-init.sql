BEGIN;

CREATE SCHEMA pgviewkit_e2e_guard;

CREATE TABLE pgviewkit_e2e_guard.database_sentinel (
    sentinel_name text PRIMARY KEY,
    sentinel_value text NOT NULL
);

INSERT INTO pgviewkit_e2e_guard.database_sentinel (
    sentinel_name,
    sentinel_value
) VALUES (
    'pgviewkit-verified-positive-v1',
    'pgviewkit-local-disposable-database-20260725'
);

COMMIT;

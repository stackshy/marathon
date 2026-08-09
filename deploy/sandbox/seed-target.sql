-- Sandbox/demo fixture only — NOT part of Marathon.
-- docker-compose mounts this into the fake "customer" target database so a
-- local `make up` comes pre-loaded with a realistic backfill scenario:
-- 1,000,000 users whose full_name is empty and needs backfilling.
CREATE TABLE users (
    id         BIGSERIAL PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name  TEXT NOT NULL,
    full_name  TEXT
);

INSERT INTO users (first_name, last_name)
SELECT 'First' || g, 'Last' || g
FROM generate_series(1, 1000000) AS g;

ANALYZE users;

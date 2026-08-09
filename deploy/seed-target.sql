-- Demo "customer" table: 1M users whose full_name needs backfilling.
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

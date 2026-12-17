-- Seeds the haul_test database used by integration tests and local runs.
-- Usage: createdb haul_test && psql -d haul_test -f scripts/seed-test-db.sql
-- Shapes mirror a typical application database plus edge cases: an enum, an
-- array, jsonb, a constrained numeric, and a table without a primary key.
CREATE TYPE request_kind AS ENUM ('live', 'dataset');
CREATE TABLE requests (
  _id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  organization_clerk_id text NOT NULL,
  api_key_clerk_id text NOT NULL,
  endpoint text NOT NULL,
  status integer NOT NULL,
  cache_hit boolean NOT NULL DEFAULT false,
  duration_ms integer NOT NULL,
  error_code text,
  request_id text NOT NULL,
  kind request_kind NOT NULL DEFAULT 'live',
  tags text[] DEFAULT '{}',
  meta jsonb,
  amount numeric(12,4),
  created_at timestamp NOT NULL DEFAULT now()
);
CREATE INDEX requests_org_created_idx ON requests (organization_clerk_id, created_at);
CREATE INDEX requests_created_idx ON requests (created_at);
CREATE TABLE terms_acceptances (
  _id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  organization_clerk_id text NOT NULL,
  accepted_by_clerk_id text NOT NULL,
  terms_version text NOT NULL,
  created_at timestamp NOT NULL DEFAULT now()
);
CREATE TABLE no_key_log (
  message text,
  seen_at timestamptz DEFAULT now(),
  n bigint
);
INSERT INTO requests (organization_clerk_id, api_key_clerk_id, endpoint, status, cache_hit, duration_ms, error_code, request_id, kind, tags, meta, amount, created_at)
SELECT 'org_' || (g % 7), 'ak_' || (g % 3), '/v1/endpoint_' || (g % 5), CASE WHEN g % 11 = 0 THEN 500 ELSE 200 END,
       g % 4 = 0, (g * 37) % 900, CASE WHEN g % 11 = 0 THEN 'upstream' END, 'req_' || g,
       CASE WHEN g % 2 = 0 THEN 'live' ELSE 'dataset' END::request_kind, ARRAY['a', 'b' || (g % 3)],
       jsonb_build_object('g', g, 'nested', jsonb_build_object('ok', true)), (g::numeric / 7), now() - (g || ' seconds')::interval
FROM generate_series(1, 250000) g;
INSERT INTO terms_acceptances (organization_clerk_id, accepted_by_clerk_id, terms_version) SELECT 'org_' || g, 'user_' || g, 'v1' FROM generate_series(1, 20) g;
INSERT INTO no_key_log (message, n) SELECT 'm' || g, g FROM generate_series(1, 100) g;
-- What the database says about itself: comments, an enum and a foreign key,
-- which discovery turns into table and column metadata.
CREATE TABLE organizations (
  clerk_id text PRIMARY KEY,
  name text NOT NULL
);
INSERT INTO organizations (clerk_id, name) SELECT 'org_' || g, 'Org ' || g FROM generate_series(0, 20) g;
ALTER TABLE terms_acceptances
  ADD CONSTRAINT terms_acceptances_organization_fk FOREIGN KEY (organization_clerk_id) REFERENCES organizations (clerk_id);
-- Whatever the database is called, so CI and throwaway copies seed the same.
DO $$ BEGIN
  EXECUTE format('COMMENT ON DATABASE %I IS %L', current_database(), 'Fixture database for haul integration tests.');
END $$;
COMMENT ON TABLE requests IS 'One row per API call.';
COMMENT ON COLUMN requests.duration_ms IS 'Time to answer, in milliseconds.';
-- A role that may read some columns of requests and not the rest, as a
-- warehouse reader is granted. A stream that leaves the others out has to
-- sync under it. Roles belong to the server, so a second seeded database
-- finds it already there.
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'haul_column_reader') THEN
    CREATE ROLE haul_column_reader;
  END IF;
END $$;
GRANT SELECT (_id, endpoint, status, created_at) ON requests TO haul_column_reader;
ANALYZE organizations;
ANALYZE;

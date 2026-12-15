-- A caller's own id for a source (PUT/DELETE /v1/sources/:externalId).
--
-- A source with an external id is one row per (owner, external id): sending it
-- again replaces it, and identical text from two external ids stays two rows.
-- Sources without one keep merging on identical text, as before.
alter table source add column if not exists external_id text;

-- Rebuilt as a partial index so it leaves external-id sources out. Both index
-- builds take a SHARE lock on source for their duration (writes wait, reads don't).
drop index if exists source_owner_content_key;
create unique index if not exists source_owner_content_key
  on source (kind, content_sha256, coalesce(owner_id, '00000000-0000-0000-0000-000000000000'::uuid))
  where external_id is null;

create unique index if not exists source_owner_external_id_key
  on source (coalesce(owner_id, '00000000-0000-0000-0000-000000000000'::uuid), external_id)
  where external_id is not null;

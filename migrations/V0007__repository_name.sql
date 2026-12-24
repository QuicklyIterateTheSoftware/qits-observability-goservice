-- The name each renamed repository has since its last rename (qits-5162), by
-- the repository's id. It wins over the name in a release, which may be from
-- before the rename. A repository that was never renamed has no row.
CREATE TABLE repository_name (
  repository_id text        PRIMARY KEY,
  name          text        NOT NULL,
  renamed_at    timestamptz NOT NULL                -- when it was renamed; an older rename does not replace it
);

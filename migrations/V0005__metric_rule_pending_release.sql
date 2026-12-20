-- SoftwareReleases that arrived while the release consumer was still catching
-- up (qits-4266). A replay reads the whole log oldest first; loading each
-- release in turn would walk every repository through every past version of
-- its observability.yml. Instead a replayed release only lands here, one row
-- per repository holding the newest version seen, and the rows are loaded once
-- the consumer has reached the head of the log.

CREATE TABLE metric_rule_pending_release (
  repository_id text        PRIMARY KEY,
  project_id    text        NOT NULL,
  repo_name     text        NOT NULL,
  version       text        NOT NULL,
  package_type  text        NOT NULL,
  package_name  text        NOT NULL,
  queued_at     timestamptz NOT NULL
);

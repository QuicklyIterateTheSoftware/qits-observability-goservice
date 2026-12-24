-- name: GetMetricRuleSource :one
SELECT * FROM metric_rule_source
WHERE repository_id = $1;

-- name: GetMetricRuleSourceForUpdate :one
SELECT * FROM metric_rule_source
WHERE repository_id = $1
FOR UPDATE;

-- name: UpsertMetricRuleSource :exec
INSERT INTO metric_rule_source (
  repository_id, project_id, repo_name, version, commit_sha,
  application, application_declared, deploys, loaded_at
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9
)
ON CONFLICT (repository_id) DO UPDATE SET
  project_id = EXCLUDED.project_id,
  repo_name = EXCLUDED.repo_name,
  version = EXCLUDED.version,
  commit_sha = EXCLUDED.commit_sha,
  application = EXCLUDED.application,
  application_declared = EXCLUDED.application_declared,
  deploys = EXCLUDED.deploys,
  loaded_at = EXCLUDED.loaded_at;

-- name: UpdateMetricRuleSourceApplication :exec
UPDATE metric_rule_source
SET application = $2
WHERE repository_id = $1 AND deploys = true;

-- name: UpdateMetricRulesApplication :exec
UPDATE metric_rule
SET application = $2, updated_at = $3
WHERE repository_id = $1;

-- name: ListMetricRulesByRepositoryForUpdate :many
SELECT * FROM metric_rule
WHERE repository_id = $1
ORDER BY rule_id ASC
FOR UPDATE;

-- name: GetMetricRule :one
SELECT * FROM metric_rule
WHERE repository_id = $1 AND rule_id = $2;

-- name: GetMetricRuleForUpdate :one
SELECT * FROM metric_rule
WHERE repository_id = $1 AND rule_id = $2
FOR UPDATE;

-- name: ListMetricRules :many
SELECT * FROM metric_rule
WHERE (sqlc.narg('project_ids')::text[] IS NULL OR project_id = ANY(sqlc.narg('project_ids')::text[]))
  AND (sqlc.narg('repository_id')::text IS NULL OR repository_id = sqlc.narg('repository_id'))
  AND (sqlc.narg('state')::varchar IS NULL OR state = sqlc.narg('state'))
ORDER BY repository_id ASC, rule_id ASC;

-- name: ListMetricRuleRepositoriesNamed :many
SELECT DISTINCT repository_id, project_id FROM metric_rule
WHERE repo_name = $1
ORDER BY project_id, repository_id
LIMIT 20;

-- name: InsertMetricRule :exec
INSERT INTO metric_rule (
  repository_id, rule_id, project_id, repo_name, application,
  version, commit_sha, definition, error, note,
  state, state_since, last_value, warming_up, covered_from, open_issue, updated_at
) VALUES (
  $1, $2, $3, $4, $5,
  $6, $7, $8, $9, $10,
  $11, $12, $13, $14, $15, $16, $17
);

-- name: UpdateMetricRuleDeclaration :exec
UPDATE metric_rule
SET project_id = $3,
    repo_name = $4,
    application = $5,
    version = $6,
    commit_sha = $7,
    definition = $8,
    error = $9,
    note = $10,
    state = $11,
    state_since = $12,
    last_value = $13,
    warming_up = $14,
    covered_from = $15,
    updated_at = $16
WHERE repository_id = $1 AND rule_id = $2;

-- name: UpdateMetricRuleEvaluation :exec
UPDATE metric_rule
SET last_value = $3,
    warming_up = $4,
    covered_from = $5,
    note = $6,
    state = $7,
    state_since = $8,
    updated_at = $9
WHERE repository_id = $1 AND rule_id = $2;

-- name: SetMetricRuleOpenIssue :execrows
UPDATE metric_rule
SET open_issue = $3
WHERE repository_id = $1 AND rule_id = $2;

-- name: DeleteMetricRule :exec
DELETE FROM metric_rule
WHERE repository_id = $1 AND rule_id = $2;

-- name: MaxMetricRuleTransitionAt :one
SELECT at FROM metric_rule_transition
WHERE repository_id = $1 AND rule_id = $2
ORDER BY at DESC
LIMIT 1;

-- name: InsertMetricRuleTransition :exec
INSERT INTO metric_rule_transition (
  repository_id, rule_id, at, from_state, to_state, value
) VALUES ($1, $2, $3, $4, $5, $6);

-- name: ListMetricRuleTransitions :many
SELECT * FROM metric_rule_transition
WHERE repository_id = $1 AND rule_id = $2
ORDER BY at DESC
LIMIT $3;

-- name: PurgeMetricRuleTransitionsBefore :execrows
DELETE FROM metric_rule_transition
WHERE at < $1;

-- name: InsertMetricRulePoint :execrows
INSERT INTO metric_rule_point (
  source_key, series_key, observed_at, metric, attributes,
  metric_type, temporality, value, histogram
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (source_key, series_key, observed_at) DO NOTHING;

-- name: ListMetricRulePoints :many
SELECT * FROM metric_rule_point
WHERE source_key = $1 AND metric = $2 AND observed_at >= $3
ORDER BY observed_at ASC;

-- name: OldestMetricRulePoint :one
SELECT observed_at FROM metric_rule_point
WHERE source_key = $1 AND metric = $2
ORDER BY observed_at ASC
LIMIT 1;

-- name: PurgeMetricRulePointsBefore :execrows
DELETE FROM metric_rule_point
WHERE observed_at < $1;

-- name: DistinctMetricRulePointPairs :many
SELECT DISTINCT source_key, metric
FROM metric_rule_point;

-- name: DeleteMetricRulePointsByPair :execrows
DELETE FROM metric_rule_point
WHERE source_key = $1 AND metric = $2;

-- name: GetMetricRulePendingReleaseForUpdate :one
SELECT * FROM metric_rule_pending_release
WHERE repository_id = $1
FOR UPDATE;

-- name: UpsertMetricRulePendingRelease :exec
INSERT INTO metric_rule_pending_release (
  repository_id, project_id, repo_name, version, package_type, package_name, queued_at
) VALUES (
  $1, $2, $3, $4, $5, $6, $7
)
ON CONFLICT (repository_id) DO UPDATE SET
  project_id = EXCLUDED.project_id,
  repo_name = EXCLUDED.repo_name,
  version = EXCLUDED.version,
  package_type = EXCLUDED.package_type,
  package_name = EXCLUDED.package_name,
  queued_at = EXCLUDED.queued_at;

-- name: ListMetricRulePendingReleases :many
SELECT * FROM metric_rule_pending_release
ORDER BY queued_at, repository_id;

-- name: DeleteMetricRulePendingRelease :exec
DELETE FROM metric_rule_pending_release
WHERE repository_id = $1 AND version = $2;

-- name: ListRepositoryNames :many
SELECT repository_id, repo_name FROM metric_rule_source
WHERE repository_id = ANY(sqlc.arg('repository_ids')::text[]);

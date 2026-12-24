-- name: RecordRepositoryName :exec
-- An event may come twice, late or in another order: the latest rename stays.
INSERT INTO repository_name (repository_id, name, renamed_at) VALUES ($1, $2, $3)
ON CONFLICT (repository_id) DO UPDATE SET name = EXCLUDED.name, renamed_at = EXCLUDED.renamed_at
WHERE repository_name.renamed_at <= EXCLUDED.renamed_at;

-- name: GetRepositoryName :one
SELECT name FROM repository_name WHERE repository_id = $1;

-- name: FollowRepositoryNames :one
-- Gives every row of a renamed repository its present name, and counts them.
-- updated_at stays: a rename is no change of the rule.
WITH source AS (
  UPDATE metric_rule_source r SET repo_name = n.name FROM repository_name n
  WHERE n.repository_id = r.repository_id AND r.repo_name <> n.name
  RETURNING 1
), rule AS (
  UPDATE metric_rule r SET repo_name = n.name FROM repository_name n
  WHERE n.repository_id = r.repository_id AND r.repo_name <> n.name
  RETURNING 1
), pending AS (
  UPDATE metric_rule_pending_release r SET repo_name = n.name FROM repository_name n
  WHERE n.repository_id = r.repository_id AND r.repo_name <> n.name
  RETURNING 1
)
SELECT ((SELECT count(*) FROM source) + (SELECT count(*) FROM rule) + (SELECT count(*) FROM pending))::bigint AS rows;

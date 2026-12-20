WITH s AS (
  SELECT layer_stack_id, name, scope_id, profile_id, head_layer_id
  FROM {s}.layer_stack
  WHERE name = $1
    AND NOT EXISTS (SELECT 1 FROM {s}.layer_stack_retired r WHERE r.layer_stack_id = layer_stack.layer_stack_id)
)
SELECT 0::bigint AS kind,
  s.layer_stack_id, s.name, s.scope_id, s.profile_id, s.head_layer_id,
  NULL::bytea, NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea
FROM s
UNION ALL
SELECT 1::bigint AS kind,
  NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id
FROM {s}.branch b
JOIN s ON s.layer_stack_id = b.layer_stack_id
WHERE b.branch_id = ANY($2::bytea[])
  AND NOT EXISTS (SELECT 1 FROM {s}.branch_retired r WHERE r.branch_id = b.branch_id)
ORDER BY 1, 9;

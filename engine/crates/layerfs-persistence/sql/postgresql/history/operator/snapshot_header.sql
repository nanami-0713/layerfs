WITH s AS (
  SELECT layer_stack_id, name, scope_id, profile_id, head_layer_id
  FROM {s}.layer_stack
  WHERE name = $1
    AND NOT EXISTS (SELECT 1 FROM {s}.layer_stack_retired r WHERE r.layer_stack_id = layer_stack.layer_stack_id)
)
SELECT 0::bigint AS kind,
  s.layer_stack_id, s.name, s.scope_id, s.profile_id, s.head_layer_id,
  NULL::bytea, NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint
FROM s
UNION ALL
SELECT 1::bigint AS kind,
  NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint
FROM (
  SELECT b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id
  FROM {s}.branch b
  JOIN s ON s.layer_stack_id = b.layer_stack_id
  WHERE NOT EXISTS (SELECT 1 FROM {s}.branch_retired r WHERE r.branch_id = b.branch_id)
  ORDER BY b.name
  LIMIT $2
) b
UNION ALL
SELECT 2::bigint AS kind,
  NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint,
  NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint
FROM {s}.branch b
JOIN s ON s.layer_stack_id = b.layer_stack_id
WHERE b.branch_id = ANY($3::bytea[])
  AND NOT EXISTS (SELECT 1 FROM {s}.branch_retired r WHERE r.branch_id = b.branch_id)
UNION ALL
SELECT 3::bigint AS kind,
  NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  NULL::bytea, NULL::bytea, NULL::text, NULL::bytea, NULL::bytea, NULL::bytea,
  t.logical, t.canonical, t.stored, t.metadata,
  (SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)::bigint / 8192
   FROM pg_class c
   WHERE c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = '{s}.store_totals'::regclass)
     AND c.relkind IN ('r', 'm')),
  0::bigint, 8192::bigint,
  t.init_entries, t.init_files, t.init_bytes, t.init_canonical, t.init_stored, t.init_metadata, t.init_millis
FROM {s}.store_totals t
WHERE t.id = 1 AND EXISTS (SELECT 1 FROM s)
ORDER BY 1, 9;

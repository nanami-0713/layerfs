SELECT y.layer_id, y.layer_stack_id, y.parent_layer_id, y.root_id,
  y.source_branch_id, y.source_commit_id, y.logical, l.overwrote_count,
  b.name
FROM {s}.layer_lineage top
JOIN {s}.layer_lineage l
  ON l.layer_stack_id = top.layer_stack_id
 AND l.height <= top.height
JOIN {s}.layer y ON y.layer_id = l.layer_id
LEFT JOIN {s}.branch b ON b.branch_id = y.source_branch_id
WHERE top.layer_id = $1
ORDER BY l.height DESC
LIMIT $2;

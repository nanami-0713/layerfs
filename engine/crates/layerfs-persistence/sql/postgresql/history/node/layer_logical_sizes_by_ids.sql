SELECT layer_id, logical FROM {s}.layer WHERE layer_id = ANY($1::bytea[]);

SELECT account_id
FROM `{state_tbl}`
WHERE {where_clause}
ORDER BY {order_sql}
LIMIT @limit

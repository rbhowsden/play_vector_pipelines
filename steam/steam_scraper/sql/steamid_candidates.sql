SELECT steamid
FROM `{state_tbl}`
WHERE {where_clause}
ORDER BY {order_sql}
LIMIT @limit

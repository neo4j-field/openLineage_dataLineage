-- Rebuilds raw.customer_segments on Redshift. The OpenLineage provider parses this SQL, so the
-- task's inputs, output and column lineage reach Neo4j with no extra code.
TRUNCATE raw.customer_segments;

INSERT INTO raw.customer_segments (customer_id, segment, total_balance, product_count, refreshed_at)
SELECT
    c.customer_id,
    CASE
        WHEN SUM(a.balance) >= 5000000000 THEN 'PRIORITY'
        WHEN SUM(a.balance) >= 500000000  THEN 'AFFLUENT'
        ELSE 'MASS'
    END                 AS segment,
    SUM(a.balance)      AS total_balance,
    COUNT(*)            AS product_count,
    GETDATE()           AS refreshed_at
FROM raw.customers c
JOIN raw.accounts a ON a.customer_id = c.customer_id
WHERE a.status = 'ACTIVE'
GROUP BY c.customer_id;

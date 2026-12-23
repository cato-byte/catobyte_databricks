-- DBUs and list-price cost per job over the last {days} days, most expensive first.
-- Each usage record is priced at the list price valid when it ended.
WITH names AS (
  SELECT workspace_id, job_id, MAX_BY(name, change_time) AS job_name
    FROM {jobs}
   GROUP BY workspace_id, job_id
)
SELECT u.workspace_id,
       u.usage_metadata.job_id                                 AS job_id,
       n.job_name,
       ROUND(SUM(u.usage_quantity), 2)                         AS dbus,
       ROUND(SUM(u.usage_quantity * p.pricing.`default`), 2)   AS list_cost,
       MAX(p.currency_code)                                    AS currency
  FROM {billing_usage} u
  LEFT JOIN {list_prices} p
         ON p.sku_name = u.sku_name
        AND p.cloud = u.cloud
        AND p.usage_unit = u.usage_unit
        AND u.usage_end_time >= p.price_start_time
        AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
  LEFT JOIN names n ON n.workspace_id = u.workspace_id AND n.job_id = u.usage_metadata.job_id
 WHERE u.usage_metadata.job_id IS NOT NULL
   AND u.usage_date >= current_date() - INTERVAL {days} DAYS
 GROUP BY u.workspace_id, u.usage_metadata.job_id, n.job_name
 ORDER BY list_cost DESC

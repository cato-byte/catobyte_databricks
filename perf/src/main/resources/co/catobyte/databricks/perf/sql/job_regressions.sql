-- Jobs whose 95th percentile duration over the last {recent_days} days is at least {min_ratio}
-- times the one of the {baseline_days} days before. Needs at least 3 runs in each period.
WITH runs AS (
  SELECT workspace_id, job_id, run_id,
         MIN(period_start_time)                                                       AS started_at,
         unix_timestamp(MAX(period_end_time)) - unix_timestamp(MIN(period_start_time)) AS seconds
    FROM {job_run_timeline}
   WHERE period_start_time >= current_timestamp() - INTERVAL {recent_days} DAYS - INTERVAL {baseline_days} DAYS
   GROUP BY workspace_id, job_id, run_id
),
periods AS (
  SELECT workspace_id, job_id,
         PERCENTILE_APPROX(seconds, 0.95) FILTER (WHERE started_at >= current_timestamp() - INTERVAL {recent_days} DAYS) AS recent_p95,
         PERCENTILE_APPROX(seconds, 0.95) FILTER (WHERE started_at <  current_timestamp() - INTERVAL {recent_days} DAYS) AS baseline_p95,
         COUNT_IF(started_at >= current_timestamp() - INTERVAL {recent_days} DAYS) AS recent_runs,
         COUNT_IF(started_at <  current_timestamp() - INTERVAL {recent_days} DAYS) AS baseline_runs
    FROM runs
   GROUP BY workspace_id, job_id
),
names AS (
  SELECT workspace_id, job_id, MAX_BY(name, change_time) AS job_name
    FROM {jobs}
   GROUP BY workspace_id, job_id
)
SELECT p.workspace_id,
       p.job_id,
       n.job_name,
       ROUND(p.baseline_p95 / 60, 1)            AS baseline_p95_minutes,
       ROUND(p.recent_p95 / 60, 1)              AS recent_p95_minutes,
       ROUND(p.recent_p95 / p.baseline_p95, 2)  AS ratio,
       p.recent_runs,
       p.baseline_runs
  FROM periods p
  LEFT JOIN names n ON n.workspace_id = p.workspace_id AND n.job_id = p.job_id
 WHERE p.recent_runs >= 3 AND p.baseline_runs >= 3
   AND p.baseline_p95 > 0
   AND p.recent_p95 >= {min_ratio} * p.baseline_p95
 ORDER BY ratio DESC

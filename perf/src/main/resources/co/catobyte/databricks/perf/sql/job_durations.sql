-- Job durations and failures over the last {days} days, one row per job, slowest first.
-- A run longer than an hour has one row per hour in job_run_timeline: it is rebuilt from them.
WITH runs AS (
  SELECT workspace_id, job_id, run_id,
         MIN(period_start_time)                   AS started_at,
         MAX(period_end_time)                     AS ended_at,
         MAX_BY(result_state, period_end_time)    AS result_state
    FROM {job_run_timeline}
   WHERE period_start_time >= current_timestamp() - INTERVAL {days} DAYS
   GROUP BY workspace_id, job_id, run_id
),
names AS (
  SELECT workspace_id, job_id, MAX_BY(name, change_time) AS job_name
    FROM {jobs}
   GROUP BY workspace_id, job_id
)
SELECT r.workspace_id,
       r.job_id,
       n.job_name,
       COUNT(*)                                                                AS runs,
       COUNT_IF(r.result_state IN ('FAILED', 'ERROR', 'TIMED_OUT'))            AS failed_runs,
       ROUND(PERCENTILE_APPROX(unix_timestamp(r.ended_at) - unix_timestamp(r.started_at), 0.5) / 60, 1)  AS p50_minutes,
       ROUND(PERCENTILE_APPROX(unix_timestamp(r.ended_at) - unix_timestamp(r.started_at), 0.95) / 60, 1) AS p95_minutes,
       MAX(r.ended_at)                                                         AS last_run_end
  FROM runs r
  LEFT JOIN names n ON n.workspace_id = r.workspace_id AND n.job_id = r.job_id
 GROUP BY r.workspace_id, r.job_id, n.job_name
 ORDER BY p95_minutes DESC

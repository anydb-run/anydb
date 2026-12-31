//! Standard `cron.job` and `cron.job_run_details` view metadata and SQL.

use anydb_spi_type::SqlType;

/// `cron.job` view column names, SQL types and nullability.
pub const JOB_VIEW_COL_LI: &[(&str, SqlType, bool)] = &[
  ("jobid", SqlType::Int8, false),
  ("schedule", SqlType::Text, false),
  ("command", SqlType::Text, false),
  ("nodename", SqlType::Text, false),
  ("nodeport", SqlType::Int4, false),
  ("database", SqlType::Text, false),
  ("username", SqlType::Text, false),
  ("active", SqlType::Bool, false),
  ("jobname", SqlType::Text, false),
];

/// `cron.job_run_details` view column names, SQL types and nullability.
pub const JOB_RUN_DETAILS_VIEW_COL_LI: &[(&str, SqlType, bool)] = &[
  ("jobid", SqlType::Int8, false),
  ("runid", SqlType::Int8, false),
  ("job_pid", SqlType::Int4, false),
  ("database", SqlType::Text, false),
  ("username", SqlType::Text, false),
  ("command", SqlType::Text, false),
  ("status", SqlType::Text, false),
  ("return_message", SqlType::Text, false),
  ("start_time", SqlType::TimestampTz, false),
  ("end_time", SqlType::TimestampTz, true),
];

/// Standard SQL query backing the `cron.job` view with row-level username isolation.
pub const JOB_VIEW_SQL: &str = "SELECT CAST(job_id AS bigint) AS jobid, expr AS schedule, command, CAST('localhost' AS text) AS nodename, 5432 AS nodeport, db_name AS database, username, enabled AS active, name AS jobname FROM anydb.cron_job WHERE username = current_user OR (username = '' AND current_setting('is_superuser') = 'on')";

/// Standard SQL query backing the `cron.job_run_details` view with username isolation.
pub const JOB_RUN_DETAILS_VIEW_SQL: &str = "SELECT CAST(job_id AS bigint) AS jobid, fire_sec AS runid, job_pid, db_name AS database, username, command, CASE WHEN state = 1 THEN 'succeeded' WHEN state = 0 OR (state = 3 AND lease_until_ms > EXTRACT(EPOCH FROM now()) * 1000) THEN 'running' ELSE 'failed' END AS status, COALESCE(NULLIF(return_message, ''), err_msg, '') AS return_message, to_timestamp(CAST(fire_sec AS double precision)) AS start_time, CASE WHEN finished_sec = 0 THEN NULL ELSE to_timestamp(CAST(finished_sec AS double precision)) END AS end_time FROM anydb.cron_run WHERE (username = current_user OR current_setting('is_superuser') = 'on')";

const _: () = assert!(JOB_VIEW_COL_LI.len() == 9);
const _: () = assert!(JOB_RUN_DETAILS_VIEW_COL_LI.len() == 10);

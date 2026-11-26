BEGIN
  INSERT INTO `${project}.${audit}.pipeline_runs`
    (dag_id, run_id, logical_date, status, message, event_ts)
  VALUES
    (p_dag_id, p_run_id, p_logical_date, p_status, p_message, CURRENT_TIMESTAMP());
END

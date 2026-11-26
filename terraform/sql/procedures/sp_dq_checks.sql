BEGIN
  -- Each ASSERT raises an error on failure, which fails the Airflow task.
  ASSERT (
    SELECT COUNT(*) FROM `${project}.${staging}.sales_stg` WHERE run_date = p_run_date
  ) > 0 AS 'DQ: staging partition is empty';

  ASSERT NOT EXISTS (
    SELECT 1 FROM `${project}.${staging}.sales_stg`
    WHERE run_date = p_run_date AND (order_id IS NULL OR order_date IS NULL)
  ) AS 'DQ: null order_id / order_date in staging';

  ASSERT NOT EXISTS (
    SELECT 1 FROM `${project}.${staging}.sales_stg`
    WHERE run_date = p_run_date AND (amount < 0 OR quantity <= 0)
  ) AS 'DQ: negative amount or non-positive quantity in staging';

  -- Everything staged for this run must now be present in the fact table.
  ASSERT NOT EXISTS (
    SELECT s.order_id
    FROM `${project}.${staging}.sales_stg` AS s
    LEFT JOIN `${project}.${curated}.fact_sales` AS f USING (order_id)
    WHERE s.run_date = p_run_date AND f.order_id IS NULL
  ) AS 'DQ: staged orders missing from fact_sales after merge';
END

BEGIN
  -- Late-arriving orders can land in any run, so rebuild every order_date
  -- this run touched rather than only p_run_date.
  DECLARE affected_dates ARRAY<DATE> DEFAULT (
    SELECT ARRAY_AGG(DISTINCT order_date IGNORE NULLS)
    FROM `${project}.${staging}.sales_stg`
    WHERE run_date = p_run_date
  );

  IF affected_dates IS NULL OR ARRAY_LENGTH(affected_dates) = 0 THEN
    SELECT 'sp_build_daily_summary: nothing to rebuild' AS result;
    RETURN;
  END IF;

  BEGIN TRANSACTION;

  DELETE FROM `${project}.${curated}.daily_sales_summary`
  WHERE sales_date IN UNNEST(affected_dates);

  INSERT INTO `${project}.${curated}.daily_sales_summary`
    (sales_date, country, order_count, unique_customers, total_quantity, total_amount, refreshed_at)
  SELECT
    order_date,
    country,
    COUNT(*),
    COUNT(DISTINCT customer_id),
    SUM(quantity),
    SUM(amount),
    CURRENT_TIMESTAMP()
  FROM `${project}.${curated}.fact_sales`
  WHERE order_date IN UNNEST(affected_dates)
  GROUP BY order_date, country;

  COMMIT TRANSACTION;
END

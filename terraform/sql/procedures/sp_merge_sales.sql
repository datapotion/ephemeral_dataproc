BEGIN
  -- Idempotent upsert of one staging partition into the fact table.
  -- Re-running the same p_run_date produces the same result.
  MERGE `${project}.${curated}.fact_sales` AS t
  USING (
    SELECT * EXCEPT (rn)
    FROM (
      SELECT
        s.*,
        ROW_NUMBER() OVER (PARTITION BY s.order_id ORDER BY s.order_ts DESC, s.ingest_ts DESC) AS rn
      FROM `${project}.${staging}.sales_stg` AS s
      WHERE s.run_date = p_run_date
        AND s.order_id IS NOT NULL
        AND s.order_date IS NOT NULL
    )
    WHERE rn = 1
  ) AS s
  ON t.order_id = s.order_id
  WHEN MATCHED THEN UPDATE SET
    customer_id   = s.customer_id,
    product_id    = s.product_id,
    quantity      = s.quantity,
    unit_price    = s.unit_price,
    amount        = s.amount,
    currency      = s.currency,
    country       = s.country,
    order_ts      = s.order_ts,
    order_date    = s.order_date,
    last_run_date = p_run_date,
    updated_at    = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id, product_id, quantity, unit_price, amount,
    currency, country, order_ts, order_date, last_run_date, created_at, updated_at
  ) VALUES (
    s.order_id, s.customer_id, s.product_id, s.quantity, s.unit_price, s.amount,
    s.currency, s.country, s.order_ts, s.order_date, p_run_date, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
  );

  SELECT FORMAT('sp_merge_sales(%t): %d rows affected', p_run_date, @@row_count) AS result;
END

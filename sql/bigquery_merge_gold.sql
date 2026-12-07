-- ============================================================================
-- Google BigQuery: Tabla Gold Particionada + Clusterizada y MERGE Idempotente
-- Optimizado para reducir bytes escaneados en consultas BI y cargas diarias.
-- ============================================================================

CREATE TABLE IF NOT EXISTS `demo-data-platform.analytics_gold.daily_revenue_mart` (
    partition_date DATE NOT NULL,
    region STRING NOT NULL,
    plan_tier STRING NOT NULL,
    transactions INT64 NOT NULL,
    unique_customers INT64 NOT NULL,
    total_revenue_clp NUMERIC NOT NULL,
    avg_ticket_clp NUMERIC NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
PARTITION BY partition_date
CLUSTER BY region, plan_tier
OPTIONS (
    description = "Capa Gold diaria de ingresos por región y plan, cargada de forma idempotente desde GCS/PySpark.",
    require_partition_filter = TRUE
);

-- Carga incremental idempotente (evita duplicados ante reintentos de Airflow / Cloud Composer)
MERGE `demo-data-platform.analytics_gold.daily_revenue_mart` AS target
USING (
    SELECT
        CAST(partition_date AS DATE) AS partition_date,
        region,
        plan_tier,
        CAST(transactions AS INT64) AS transactions,
        CAST(unique_customers AS INT64) AS unique_customers,
        CAST(total_revenue_clp AS NUMERIC) AS total_revenue_clp,
        CAST(avg_ticket_clp AS NUMERIC) AS avg_ticket_clp,
        CURRENT_TIMESTAMP() AS updated_at
    FROM `demo-data-platform.analytics_staging.daily_revenue_stage`
) AS source
ON target.partition_date = source.partition_date
   AND target.region = source.region
   AND target.plan_tier = source.plan_tier
WHEN MATCHED THEN
    UPDATE SET
        transactions = source.transactions,
        unique_customers = source.unique_customers,
        total_revenue_clp = source.total_revenue_clp,
        avg_ticket_clp = source.avg_ticket_clp,
        updated_at = source.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        partition_date,
        region,
        plan_tier,
        transactions,
        unique_customers,
        total_revenue_clp,
        avg_ticket_clp,
        updated_at
    )
    VALUES (
        source.partition_date,
        source.region,
        source.plan_tier,
        source.transactions,
        source.unique_customers,
        source.total_revenue_clp,
        source.avg_ticket_clp,
        source.updated_at
    );

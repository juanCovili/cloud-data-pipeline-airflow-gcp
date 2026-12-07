-- ============================================================================
-- Consultas Analíticas y Optimización SQL (Estándar Oracle / SQL Server)
-- Caso de uso: Extracción incremental, deduplicación, ranking de clientes y
-- detección de caídas de facturación mes contra mes (MoM).
-- ============================================================================

-- 1. Índices compuestos recomendados para evitar Full Table Scans en cargas diarias
-- (Sintaxis compatible con Oracle y SQL Server)
CREATE INDEX idx_fact_events_date_region
    ON fact_events (partition_date, region, status);

CREATE INDEX idx_fact_events_customer_ts
    ON fact_events (customer_id, event_ts);

-- 2. Deduplicación + Participación Regional + Ranking Top-N con CTEs y Window Functions
WITH deduplicated_events AS (
    SELECT
        e.event_id,
        e.customer_id,
        e.plan_tier,
        e.region,
        e.amount_clp,
        e.event_ts,
        e.partition_date,
        ROW_NUMBER() OVER (
            PARTITION BY e.event_id
            ORDER BY e.event_ts DESC
        ) AS dup_rank
    FROM fact_events e
    WHERE e.status = 'COMPLETED'
      AND e.amount_clp > 0
),
customer_metrics AS (
    SELECT
        region,
        customer_id,
        COUNT(*) AS total_tx,
        SUM(amount_clp) AS customer_revenue_clp,
        AVG(amount_clp) AS avg_ticket_clp
    FROM deduplicated_events
    WHERE dup_rank = 1
    GROUP BY region, customer_id
),
region_benchmarks AS (
    SELECT
        cm.region,
        cm.customer_id,
        cm.total_tx,
        cm.customer_revenue_clp,
        cm.avg_ticket_clp,
        ROUND(
            cm.customer_revenue_clp * 100.0
            / NULLIF(SUM(cm.customer_revenue_clp) OVER (PARTITION BY cm.region), 0),
            2
        ) AS region_share_pct,
        DENSE_RANK() OVER (
            PARTITION BY cm.region
            ORDER BY cm.customer_revenue_clp DESC
        ) AS revenue_rank
    FROM customer_metrics cm
)
-- Subconsulta correlacionada para filtrar solo clientes por sobre el promedio de su región
SELECT
    rb.region,
    rb.customer_id,
    rb.total_tx,
    rb.customer_revenue_clp,
    rb.region_share_pct,
    rb.revenue_rank
FROM region_benchmarks rb
WHERE rb.revenue_rank <= 10
  AND rb.customer_revenue_clp > (
      SELECT AVG(cm2.customer_revenue_clp)
      FROM customer_metrics cm2
      WHERE cm2.region = rb.region
  )
ORDER BY rb.region, rb.revenue_rank;

# Cloud Data Pipeline — Python, PySpark, Apache Airflow & GCP (BigQuery / GCS)

Pipeline modular de Ingeniería de Datos bajo arquitectura **Medallion (Bronze → Silver → Gold)** diseñado para integración, transformación, aseguramiento de calidad (QA) y carga incremental idempotente desde bases relacionales (Oracle / SQL Server) hacia **Google Cloud Platform (Cloud Storage + BigQuery)**, orquestado con **Apache Airflow / Cloud Composer** y **PySpark**.

---

## Arquitectura del Pipeline

```mermaid
flowchart LR
    A["Fuentes Relacionales<br/>Oracle / SQL Server"] -->|Extracción incremental Python| B["Capa Bronze<br/>Google Cloud Storage (GCS)"]
    B -->|Procesamiento distribuido<br/>PySpark / Dataproc| C["Capa Silver<br/>Parquet deduplicado y validado"]
    C -->|Data Quality Gate<br/>pytest / Reglas QA| D{"¿QA OK?"}
    D -->|No| E["Alerta y Bloqueo<br/>Reintento Airflow"]
    D -->|Sí| F["Capa Gold<br/>BigQuery MERGE Idempotente<br/>(Partition + Cluster)"]
    G["Apache Airflow /<br/>Cloud Composer DAG"] -.->|Orquesta y monitorea| B
    G -.-> C
    G -.-> F
```

---

## Componentes Clave

- **`src/extract.py`**: Generación de datos sintéticos reproducibles (incluyendo duplicados, montos inválidos y estados fallidos) y escritura en capa Bronze.
- **`src/transform.py`**: Limpieza, deduplicación por `event_id`, agregación Gold y validación de analítica SQL con **CTEs y Window Functions (`ROW_NUMBER`, `SUM() OVER`)**.
- **`src/spark_job.py`**: Job **PySpark** listo para Dataproc Serverless / Spark con deduplicación por ventana (`Window.partitionBy`) y escritura Parquet particionada.
- **`src/quality.py`**: **Data Quality Gate** que verifica esquema, clave única, no nulos y montos positivos antes de promover datos a Gold.
- **`dags/gcp_medallion_etl_dag.py`**: DAG de **Apache Airflow / Cloud Composer** (`@daily`, `catchup=False`, `retries=2`, `max_active_runs=1`).
- **`sql/oracle_sqlserver_analytics.sql`**: Índices compuestos, CTEs encadenadas, Window Functions (`ROW_NUMBER`, `DENSE_RANK`) y subconsultas correlacionadas para Oracle / SQL Server.
- **`sql/bigquery_merge_gold.sql`**: DDL de tabla Gold con `PARTITION BY partition_date`, `CLUSTER BY region, plan_tier`, `require_partition_filter = TRUE` y `MERGE` idempotente.
- **`tests/test_pipeline.py`**: Suite automatizada en **pytest** (deduplicación, fallo controlado del QA Gate, consistencia financiera Silver ↔ Gold, ejecución E2E de tareas Airflow y validación de artefactos PySpark/SQL).

---

## Ejecución Local y Pruebas QA

```bash
# 1. Instalar dependencias ligeras de ejecución y QA
pip install -r requirements.txt

# 2. Ejecutar el pipeline completo Medallion + QA Gate + SQL Analytics
python main.py

# 3. Ejecutar suite de pruebas QA automatizadas
pytest -v
```

### Ejecución en Docker
```bash
docker build -t cloud-data-pipeline-airflow-gcp .
docker run --rm cloud-data-pipeline-airflow-gcp
```

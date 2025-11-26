# Proyecto Final: Cloud Provider Analytics
**Autor:** Facundo Zubeldia  
**Materia:** Minería de Datos II — ISTEA  
**Año:** 2025  
**Entorno:** Google Colab + Google Drive + PySpark + Cassandra (AstraDB)
**En el pdf esta el planeamiento del proyecto entregado en la parte 1 de la materia**

---

## Descripción general

Este proyecto desarrolla un **pipeline de analítica para un proveedor de servicios en la nube**, capaz de procesar datos operativos y financieros en **tiempo casi real (near real-time)**.  

La solución implementa una **arquitectura Kappa** sobre **Google Colab y PySpark**, con almacenamiento intermedio en **Parquet** en google drive y publicación final de *marts analíticos* en **AstraDB (Cassandra)**.

El flujo cubre todas las etapas del ciclo ETL:
- **Landing → Bronze → Silver → Gold → Serving layer**

---

## Arquitectura general

Landing (crudo)
├── CSV + JSONL originales
│ ├── customers_orgs.csv
│ ├── users.csv
│ ├── resources.csv
│ ├── support_tickets.csv
│ ├── marketing_touches.csv
│ ├── nps_surveys.csv
│ ├── billing_monthly.csv
│ └── usage_events_stream/*.jsonl ← streaming incremental
↓
Bronze (raw estándar)
├── Tipificación de tipos
├── Deduplicación y marcas de ingesta
↓
Silver (conformado)
├── Limpieza y normalización
├── Tratamiento de nulos y outliers
├── Enriquecimiento con joins (orgs + users + resources)
├── Cálculo de métricas y features (costos, emisiones, tokens)
↓
Gold (marts analíticos)
├── FinOps, Soporte y Producto
└── Exportado a AstraDB
↓
Serving (AstraDB)
├── Consultas analíticas desde CQL Console o Colab
└── Base de datos: keyspace_facu


---

## Tecnologías utilizadas

| Componente | Tecnología |
|-------------|-------------|
| Procesamiento distribuido | **Apache Spark (PySpark)** |
| Streaming | **Structured Streaming (JSONL incremental)** |
| Almacenamiento intermedio | **Google Drive + Parquet** |
| Base de datos analítica | **AstraDB (Cassandra)** |
| Lenguaje principal | **Python 3 (Google Colab)** |

---

## Capas del Data Lake

### 🥉 Bronze
- Lectura batch de los **CSV maestros** y streaming de **usage_events**.
- Estandarización de esquema y marcas de ingesta (`ingest_ts`, `source_file`).
- Dedupe por `event_id`.

### 🥈 Silver
- **Limpieza y normalización:** nulos, formatos de fechas, tipos inconsistentes.
- **Enriquecimiento:** joins entre `usage_events`, `orgs`, `users`, y `resources`.
- **Features calculadas:**
  - `daily_cost_usd`, `daily_carbon_kg`, `daily_genai_tokens`, `avg_value`
- **Anomalías:** detección mediante *percentil 99 (z-score simplificado)*.
- Se reemplazó la *quarantine* por **controles de validación y flags de anomalías**, evitando duplicar almacenamiento y priorizando idempotencia del stream.

### 🥇 Gold
Creación de **marts de negocio** en Parquet y luego replicados a AstraDB:

| Mart | Propósito | Grano |
|------|------------|-------|
| `org_daily_usage_by_service` | Costos y consumo diario | org_id, service, date |
| `revenue_by_org_month` | Facturación mensual | org_id, month |
| `cost_anomaly_mart` | Seguimiento de anomalías | org_id, service, date |
| `tickets_by_org_date` | Desempeño de soporte | org_id, date, severity |
| `genai_tokens_by_org_date` | Tokens e impacto económico de GenAI | org_id, date |

---

## Serving Layer – AstraDB (Cassandra)

- **Keyspace:** `keyspace_facu`
- **Tablas creadas:** las cinco tablas Gold listadas arriba.  
- **Carga:** ejecutada con el driver `cassandra-driver` desde PySpark, mediante inserciones dinámicas (`INSERT INTO … VALUES …`).

### Consultas ejecutadas (CQL)
1. Costos y requests diarios por organización y servicio  
2. Top 5 servicios por costo acumulado (últimos 14 días)  
3. Evolución de tickets críticos y tasa de SLA breach  
4. Revenue mensual con créditos e impuestos aplicados  
5. Tokens GenAI y costo estimado diario  

---

## Justificación de la arquitectura

Se eligió una **arquitectura Kappa** en lugar de Lambda, dado que:
- Todo el flujo puede modelarse como stream (incluso los CSV como backfill).
- Simplifica el mantenimiento y evita duplicidad de pipelines batch/stream.
- Se ejecuta en **Colab**, un entorno sin scheduler persistente, por lo que el enfoque *re-streaming* es más estable y reproducible.

---

## Control de calidad y decisiones clave

- **Validaciones de integridad:** verificación de `org_id` entre todas las tablas.  
- **Imputación de nulos:** reemplazo por valores base o 0 según contexto.  
- **Consistencia de tipos:** conversiones explícitas (`StringType` → `DoubleType`).  
- **Anomalías:** no se eliminan, se etiquetan (`is_anomaly = true`).
- **Sin quarantine:** se implementaron verificaciones en línea dentro del stream, priorizando integridad y reproducibilidad.

---

## Resultados finales

- 8 datasets procesados desde Landing.  
- 43.000+ eventos de uso integrados vía streaming.  
- 5 marts Gold cargados exitosamente en AstraDB.  
- Consultas ejecutadas correctamente en CQL desde Colab.  

---

## Archivos incluidos

| Archivo | Descripción |
|----------|--------------|
| `notebook_final.ipynb` | Notebook completo con todas las etapas |
| `data_exports/*.csv` | Exports desde AstraDB (opcional) |
| `README.md` | Documento actual |
| `secure-connect-db.zip` + `token.json` | Credenciales de conexión (no se incluyen en entrega pública) |

---

## Próximos pasos (futuros)
- Implementar cuarentena automática con Great Expectations.  
- Dashboards en Superset / Power BI.  
- Pipeline automatizado en Dataproc o Airflow.

---

**Autor:** *Facundo Zubeldia*  
*Minería de Datos II — ISTEA (2025)*

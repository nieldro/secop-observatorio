# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingesta SECOP II → Bronze (Delta)
# MAGIC
# MAGIC 1. Descarga incremental desde la API (reutiliza el paquete `secop_observatorio` del repo)
# MAGIC    y la deja **tal cual** en un Volume de Unity Catalog (zona *landing*).
# MAGIC 2. Carga cada lote a la tabla Delta `workspace.secop_bronze.contratos_raw` de forma
# MAGIC    **idempotente**: reejecutar el mismo lote reemplaza sus filas, no las duplica.
# MAGIC
# MAGIC Hay **dos flujos** (ver ADR 0003): `updated` (filas con `ultima_actualizacion`) y
# MAGIC `undated` (el ~35 % sin esa fecha, que se sigue por `fecha_de_firma`).
# MAGIC
# MAGIC **Parámetros** (widgets, arriba):
# MAGIC `streams` (`updated`, `undated` o ambos separados por coma),
# MAGIC `since` (fecha ISO; vacío = usar la marca de agua guardada),
# MAGIC `max_pages` (vacío = sin límite) y `page_size`.
# MAGIC
# MAGIC **Carga histórica**: usa `reset_state = si`, `since = 2024-01-01`, `max_pages = 5` y
# MAGIC `max_chunks` alto (p. ej. 15). Cada flujo se descarga por tandas de `max_pages` páginas,
# MAGIC cada tanda se carga a Delta y la siguiente continúa desde donde terminó la anterior.
# MAGIC Si la corrida se interrumpe, se repite con `reset_state = no` y `since` vacío: continúa.

# COMMAND ----------

# MAGIC %pip install -q tenacity

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("streams", "updated,undated", "streams")
dbutils.widgets.text("since", "2026-12-01", "since (ISO, vacío = marca de agua)")
dbutils.widgets.text("max_pages", "1", "max_pages (vacío = sin límite)")
dbutils.widgets.text("page_size", "50000", "page_size")
dbutils.widgets.text("max_chunks", "1", "max_chunks (tandas por flujo)")
dbutils.widgets.dropdown("reset_state", "no", ["no", "si"], "reset_state (borra marcas de agua)")

# COMMAND ----------

import os
import sys
from pathlib import Path

# El notebook vive en <repo>/notebooks; el paquete, en <repo>/src.
sys.path.insert(0, str(Path(os.getcwd()).parent / "src"))

from secop_observatorio.pipeline import DEFAULT_DATASET, STREAMS, run_ingestion
from secop_observatorio.socrata import SocrataClient

CATALOG, SCHEMA, VOLUME = "workspace", "secop_bronze", "landing"
TABLE = f"{CATALOG}.{SCHEMA}.contratos_raw"
LANDING = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

# COMMAND ----------


def secret_or_none(key: str) -> str | None:
    """Credenciales opcionales desde un secret scope; sin ellas la API limita el ritmo."""
    try:
        return dbutils.secrets.get(scope="secop", key=key)
    except Exception:
        return None


client = SocrataClient(
    DEFAULT_DATASET,
    api_key_id=secret_or_none("socrata_key_id"),
    api_key_secret=secret_or_none("socrata_key_secret"),
    page_size=int(dbutils.widgets.get("page_size")),
)
max_pages_raw = dbutils.widgets.get("max_pages").strip()
max_pages = int(max_pages_raw) if max_pages_raw else None
max_chunks = int(dbutils.widgets.get("max_chunks"))
since = dbutils.widgets.get("since").strip() or None
selected = [s.strip() for s in dbutils.widgets.get("streams").split(",") if s.strip()]
print(
    "Credenciales de Socrata:", "sí" if secret_or_none("socrata_key_id") else "no (sin autenticar)"
)

if dbutils.widgets.get("reset_state") == "si":
    for name in selected:
        state_file = LANDING / "state" / f"watermark_{name}.json"
        if state_file.exists():
            state_file.unlink()
            print(f"[{name}] marca de agua borrada")

# COMMAND ----------


def load_to_bronze(result) -> None:
    """Carga un lote a Delta. Bronze = lo que llegó, sin transformar.

    `primitivesAsString` evita que Spark adivine tipos: la API entrega todo como texto y los
    tipos se aplican en silver, donde se pueden validar.
    """
    batch_df = spark.read.option("primitivesAsString", "true").json(str(result.batch_dir))
    (
        batch_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_id = '{result.batch_id}'")  # idempotencia por lote
        .option("mergeSchema", "true")  # tolera columnas nuevas de la API
        .saveAsTable(TABLE)
    )


for name in selected:
    stream = STREAMS[name]
    cursor = since
    for chunk in range(1, max_chunks + 1):
        result = run_ingestion(
            client,
            bronze_dir=LANDING / "bronze",
            state_path=LANDING / "state" / f"watermark_{name}.json",
            stream=stream,
            dataset_id=DEFAULT_DATASET,
            # Tandas 2+ continúan desde el cursor explícito (sin ventana de relectura): así
            # una tanda pequeña siempre avanza y la carga histórica no se atasca.
            since=cursor,
            max_pages=max_pages,
        )
        print(
            f"[{name}] tanda {chunk}: páginas={result.pages} filas={result.rows} "
            f"marca={result.watermark}"
        )
        if result.rows == 0:
            print(f"[{name}] sin filas nuevas.")
            break
        load_to_bronze(result)
        agotado = max_pages is None or result.pages < max_pages
        if agotado:
            print(f"[{name}] fuente agotada: cargado todo hasta {result.watermark}")
            break
        if result.watermark == cursor:
            print(f"[{name}] AVISO: la tanda no avanzó; se detiene para no repetir en bucle.")
            break
        cursor = result.watermark

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   split(_batch_id, ':')[1]       AS flujo,
# MAGIC   count(*)                       AS filas,
# MAGIC   count(DISTINCT id_contrato)    AS contratos_distintos,
# MAGIC   min(ultima_actualizacion)      AS actualizacion_desde,
# MAGIC   max(ultima_actualizacion)      AS actualizacion_hasta,
# MAGIC   count(DISTINCT _batch_id)      AS lotes
# MAGIC FROM workspace.secop_bronze.contratos_raw
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

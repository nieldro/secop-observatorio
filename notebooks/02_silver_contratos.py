# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze → Silver (contratos)
# MAGIC
# MAGIC Procesa los lotes de bronze que aún no se han procesado (o que fueron reemplazados):
# MAGIC
# MAGIC 1. **Limpia y tipa** con el SQL del paquete (`secop_observatorio.silver_sql`, con pruebas).
# MAGIC 2. **Valida**: los registros que incumplen reglas duras van a `contratos_cuarentena`
# MAGIC    con el motivo; el resto va a `contratos`. (ADR 0005)
# MAGIC 3. **`MERGE INTO`** por `id_contrato`: idempotente, y solo actualiza si el dato es más
# MAGIC    reciente y realmente cambió (`_row_hash`).
# MAGIC 4. **Minimiza datos personales**: sin datos bancarios ni de funcionarios; las personas
# MAGIC    naturales quedan seudonimizadas. (ADR 0004)
# MAGIC 5. Un contrato nunca está a la vez en silver y en cuarentena.

# COMMAND ----------

import os
import sys
from pathlib import Path

import pyspark.sql.functions as F

sys.path.insert(0, str(Path(os.getcwd()).parent / "src"))

from secop_observatorio.silver_sql import REQUIRED_RAW_COLUMNS, silver_select_sql

CATALOG = "workspace"
BRONZE = f"{CATALOG}.secop_bronze.contratos_raw"
SCHEMA = f"{CATALOG}.secop_silver"
SILVER = f"{SCHEMA}.contratos"
QUARANTINE = f"{SCHEMA}.contratos_cuarentena"
BATCHES = f"{SCHEMA}.lotes_procesados"
CONFIG = f"{SCHEMA}._config"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CONFIG} (clave STRING, valor STRING)")
spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {BATCHES} (
      batch_id STRING, ingested_at STRING, filas_bronze BIGINT,
      filas_validas BIGINT, filas_cuarentena BIGINT, procesado_en TIMESTAMP)
    """
)

# Sal del seudónimo: se genera una sola vez y vive solo en esta tabla (no en el repositorio).
# Si se cambia, todos los seudónimos cambian: no regenerarla. (Ver límites en el ADR 0004.)
if spark.sql(f"SELECT 1 FROM {CONFIG} WHERE clave = 'pii_salt'").count() == 0:
    spark.sql(f"INSERT INTO {CONFIG} VALUES ('pii_salt', uuid())")
spark.sql(f"SELECT valor AS salt FROM {CONFIG} WHERE clave = 'pii_salt'").createOrReplaceTempView(
    "cfg"
)

# COMMAND ----------


def ensure_table(name: str, df, cluster_by: str) -> None:
    """Crea la tabla con el esquema de `df`; usa liquid clustering si el entorno lo permite."""
    if spark.catalog.tableExists(name):
        return
    df.limit(0).createOrReplaceTempView("_schema")
    try:
        spark.sql(f"CREATE TABLE {name} CLUSTER BY ({cluster_by}) AS SELECT * FROM _schema")
    except Exception as exc:  # se informa y se usa el plan B
        print(f"Sin liquid clustering en {name} ({type(exc).__name__}); creando sin clustering")
        spark.sql(f"CREATE TABLE {name} AS SELECT * FROM _schema")


def with_expected_columns(df):
    """Tolera deriva de esquema: si la API quitó una columna, se rellena con NULL y se avisa."""
    for column in REQUIRED_RAW_COLUMNS:
        if column not in df.columns:
            print(f"AVISO: falta la columna '{column}' en bronze; se rellena con NULL")
            dtype = "struct<url:string>" if column == "urlproceso" else "string"
            df = df.withColumn(column, F.lit(None).cast(dtype))
    return df


# COMMAND ----------

pending = spark.sql(
    f"""
    SELECT b.batch_id, b.ingested_at, b.filas
    FROM (
      SELECT _batch_id AS batch_id, max(_ingested_at) AS ingested_at, count(*) AS filas
      FROM {BRONZE} GROUP BY _batch_id
    ) b
    LEFT ANTI JOIN {BATCHES} p ON p.batch_id = b.batch_id AND p.ingested_at = b.ingested_at
    ORDER BY b.ingested_at
    """
).collect()
print(f"Lotes pendientes: {[r.batch_id for r in pending] or 'ninguno'}")

# COMMAND ----------

NEWER = "to_timestamp(s._ingested_at) > to_timestamp(t._ingested_at)"

for batch in pending:
    bid, ingested_at = batch.batch_id, batch.ingested_at
    raw = with_expected_columns(spark.table(BRONZE).where(F.col("_batch_id") == bid))
    raw.createOrReplaceTempView("bronze_batch")

    flagged = spark.sql(
        silver_select_sql("bronze_batch", hash_fn=lambda e: f"sha2({e}, 256)", cfg_relation="cfg")
    )
    flagged.createOrReplaceTempView("flagged")
    spark.sql(
        "CREATE OR REPLACE TEMP VIEW ok AS "
        "SELECT * EXCEPT (motivos_rechazo) FROM flagged WHERE motivos_rechazo = ''"
    )
    spark.sql(
        "CREATE OR REPLACE TEMP VIEW bad AS SELECT * FROM flagged WHERE motivos_rechazo <> ''"
    )
    ensure_table(SILVER, spark.table("ok"), "nit_entidad, fecha_de_firma")
    ensure_table(QUARANTINE, spark.table("bad"), "id_contrato")

    # Un contrato que dejó de cumplir las reglas sale de silver; uno que ya las cumple sale de
    # cuarentena. Así nunca queda en las dos tablas.
    spark.sql(
        f"MERGE INTO {SILVER} t USING bad s ON t.id_contrato = s.id_contrato "
        f"WHEN MATCHED AND {NEWER} THEN DELETE"
    )
    spark.sql(
        f"MERGE INTO {QUARANTINE} t USING ok s ON t.id_contrato = s.id_contrato "
        f"WHEN MATCHED AND {NEWER} THEN DELETE"
    )
    # Solo se reescribe si el dato es más reciente Y cambió de verdad.
    spark.sql(
        f"""
        MERGE INTO {SILVER} t USING ok s ON t.id_contrato = s.id_contrato
        WHEN MATCHED AND {NEWER} AND s._row_hash <> t._row_hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    spark.sql(
        f"""
        MERGE INTO {QUARANTINE} t USING bad s ON t.id_contrato = s.id_contrato
        WHEN MATCHED AND {NEWER} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    counts = spark.sql(
        "SELECT count(*) AS n, sum(CASE WHEN motivos_rechazo = '' THEN 1 ELSE 0 END) AS ok "
        "FROM flagged"
    ).first()
    n_ok, n_bad = int(counts.ok or 0), int(counts.n) - int(counts.ok or 0)
    spark.sql(f"DELETE FROM {BATCHES} WHERE batch_id = '{bid}'")
    spark.sql(
        f"INSERT INTO {BATCHES} VALUES ('{bid}', '{ingested_at}', {batch.filas}, "
        f"{n_ok}, {n_bad}, current_timestamp())"
    )
    print(f"{bid}: bronze={batch.filas} válidas={n_ok} cuarentena={n_bad}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificaciones (contrato de datos de silver)
# MAGIC Si alguna falla, el notebook se detiene.

# COMMAND ----------

checks = {
    "id_contrato único en silver": f"SELECT count(*) - count(DISTINCT id_contrato) FROM {SILVER}",
    "id_contrato único en cuarentena": (
        f"SELECT count(*) - count(DISTINCT id_contrato) FROM {QUARANTINE}"
    ),
    "ningún contrato en silver y cuarentena a la vez": (
        f"SELECT count(*) FROM {SILVER} s JOIN {QUARANTINE} q ON s.id_contrato = q.id_contrato"
    ),
    "silver sin valores <= 0 ni nulos": (
        f"SELECT count(*) FROM {SILVER} WHERE valor_del_contrato IS NULL OR valor_del_contrato <= 0"
    ),
    "silver sin fecha de firma nula": (
        f"SELECT count(*) FROM {SILVER} WHERE fecha_de_firma IS NULL"
    ),
    "silver sin proveedor nulo": f"SELECT count(*) FROM {SILVER} WHERE proveedor_id IS NULL",
    "personas naturales sin nombre": (
        f"SELECT count(*) FROM {SILVER} "
        "WHERE proveedor_tipo_persona = 'natural' AND proveedor_nombre IS NOT NULL"
    ),
}
failed = {name: spark.sql(q).first()[0] for name, q in checks.items()}
failed = {name: n for name, n in failed.items() if n != 0}
assert not failed, f"Verificaciones fallidas: {failed}"

sensitive = {"n_mero_de_cuenta", "nombre_del_banco", "nombre_supervisor", "documento_proveedor"}
leaked = sensitive & set(spark.table(SILVER).columns)
assert not leaked, f"Columnas sensibles en silver: {leaked}"
print("Todas las verificaciones pasaron.")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'silver' AS tabla, count(*) AS filas FROM workspace.secop_silver.contratos
# MAGIC UNION ALL
# MAGIC SELECT 'cuarentena', count(*) FROM workspace.secop_silver.contratos_cuarentena

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Por qué se rechaza
# MAGIC SELECT motivo, count(*) AS contratos
# MAGIC FROM (
# MAGIC   SELECT explode(split(motivos_rechazo, ',')) AS motivo
# MAGIC   FROM workspace.secop_silver.contratos_cuarentena
# MAGIC )
# MAGIC GROUP BY motivo
# MAGIC ORDER BY contratos DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT modalidad_normalizada, proveedor_tipo_persona, count(*) AS contratos,
# MAGIC        round(sum(valor_del_contrato) / 1e9, 1) AS miles_de_millones_cop
# MAGIC FROM workspace.secop_silver.contratos
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY contratos DESC

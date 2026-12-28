"""SQL de la capa silver: limpieza, tipos, reglas de calidad y minimización de datos personales.

El SQL se mantiene deliberadamente en un subconjunto portable entre Spark SQL (Databricks) y
DuckDB, para poder probar las reglas en local y en CI sin un clúster. Lo que difiere entre
motores (la función de hash) se inyecta como parámetro.

Reglas de rechazo (van a cuarentena, ADR 0005):
    valor_nulo, valor_no_positivo, sin_fecha_de_firma, firma_futura, sin_proveedor
Señales blandas (el registro pasa a silver, pero marcado): dq_fechas_invertidas,
    dq_pagado_mayor_valor.

Datos personales (ADR 0004): no se llevan a silver los datos bancarios ni los de
representantes, ordenadores del gasto, supervisores y ordenadores de pago. El proveedor
persona natural se identifica solo con un seudónimo (hash con sal); el nombre solo se conserva
para personas jurídicas (NIT).
"""

from __future__ import annotations

from collections.abc import Callable

SENTINELS = ("no definido", "sin descripcion", "sin descripción")

TEXT_COLUMNS = (
    "nombre_entidad",
    "nit_entidad",
    "codigo_entidad",
    "departamento",
    "ciudad",
    "orden",
    "sector",
    "rama",
    "entidad_centralizada",
    "proceso_de_compra",
    "id_contrato",
    "referencia_del_contrato",
    "estado_contrato",
    "codigo_de_categoria_principal",
    "descripcion_del_proceso",
    "objeto_del_contrato",
    "tipo_de_contrato",
    "modalidad_de_contratacion",
    "justificacion_modalidad_de",
    "tipodocproveedor",
    "codigo_proveedor",
    "es_grupo",
    "es_pyme",
    "origen_de_los_recursos",
    "destino_gasto",
)
DATE_COLUMNS = (
    "fecha_de_firma",
    "fecha_de_inicio_del_contrato",
    "fecha_de_fin_del_contrato",
    "ultima_actualizacion",
)
MONEY_COLUMNS = (
    "valor_del_contrato",
    "valor_de_pago_adelantado",
    "valor_facturado",
    "valor_pendiente_de_pago",
    "valor_pagado",
    "valor_pendiente_de_ejecucion",
    "saldo_cdp",
    "saldo_vigencia",
)
INT_COLUMNS = ("dias_adicionados",)
LINEAGE_COLUMNS = ("_source", "_batch_id", "_ingested_at")

# Columnas de bronze que silver necesita leer (las demás, incluidas las sensibles, se ignoran).
REQUIRED_RAW_COLUMNS = (
    *TEXT_COLUMNS,
    *DATE_COLUMNS,
    *MONEY_COLUMNS,
    *INT_COLUMNS,
    "documento_proveedor",
    "proveedor_adjudicado",
    "urlproceso",
    *LINEAGE_COLUMNS,
)

HashFn = Callable[[str], str]


def clean_text(column: str) -> str:
    """Recorta espacios y convierte vacíos y marcadores tipo «No Definido» en NULL."""
    sentinels = ", ".join(f"'{s}'" for s in SENTINELS)
    return (
        f"CASE WHEN {column} IS NULL OR trim({column}) = '' "
        f"OR lower(trim({column})) IN ({sentinels}) THEN NULL ELSE trim({column}) END"
    )


def normalize_modalidad(column: str) -> str:
    """Agrupa las variantes de la modalidad (con/sin tilde, «con ofertas», etc.)."""
    folded = f"translate(lower({column}), 'áéíóú', 'aeiou')"
    return (
        f"CASE WHEN {column} IS NULL THEN NULL "
        f"WHEN {folded} LIKE '%directa%' THEN 'Contratación directa' "
        f"WHEN {folded} LIKE '%regimen especial%' THEN 'Régimen especial' "
        f"WHEN {folded} LIKE '%minima cuantia%' THEN 'Mínima cuantía' "
        f"WHEN {folded} LIKE '%seleccion abreviada%' THEN 'Selección abreviada' "
        f"WHEN {folded} LIKE '%concurso de meritos%' THEN 'Concurso de méritos' "
        f"WHEN {folded} LIKE '%licitacion publica%' THEN 'Licitación pública' "
        f"ELSE 'Otra' END"
    )


def _document(column: str) -> str:
    """Documento sin puntos, guiones ni espacios (p. ej. «14250358.» -> «14250358»)."""
    cleaned = clean_text(column)
    return f"replace(replace(replace(({cleaned}), '.', ''), '-', ''), ' ', '')"


def silver_select_sql(
    source: str,
    *,
    hash_fn: HashFn,
    cfg_relation: str = "cfg",
    now_expr: str = "now()",
) -> str:
    """Devuelve un SELECT con todas las filas de ``source`` ya limpias, tipadas y evaluadas.

    - ``source``: relación con las columnas de ``REQUIRED_RAW_COLUMNS`` (un lote de bronze).
    - ``cfg_relation``: relación de una fila con la columna ``salt`` (sal del seudónimo).
    - ``hash_fn``: recibe una expresión SQL de texto y devuelve el SQL de su hash hexadecimal.
    - La columna ``motivos_rechazo`` es '' si el registro es válido, o una lista separada por
      comas con las reglas que incumple.
    """
    text_sel = ",\n    ".join(f"{clean_text(c)} AS {c}" for c in TEXT_COLUMNS)
    date_sel = ",\n    ".join(f"try_cast({c} AS TIMESTAMP) AS {c}" for c in DATE_COLUMNS)
    money_sel = ",\n    ".join(f"try_cast({c} AS DECIMAL(20,2)) AS {c}" for c in MONEY_COLUMNS)
    int_sel = ",\n    ".join(f"try_cast({c} AS BIGINT) AS {c}" for c in INT_COLUMNS)
    lineage_sel = ", ".join(LINEAGE_COLUMNS)

    business_columns = [
        *TEXT_COLUMNS,
        "modalidad_normalizada",
        *DATE_COLUMNS,
        *MONEY_COLUMNS,
        *INT_COLUMNS,
        "proveedor_tipo_persona",
        "proveedor_id",
        "proveedor_nombre",
        "url_proceso",
    ]
    row_hash = hash_fn(
        "concat_ws('|', "
        + ", ".join(f"coalesce(cast({c} AS STRING), '')" for c in business_columns)
        + ")"
    )
    business_sel = ",\n  ".join(business_columns)

    return f"""
WITH latest AS (
  SELECT * FROM (
    SELECT s.*, row_number() OVER (
      PARTITION BY id_contrato
      ORDER BY try_cast(ultima_actualizacion AS TIMESTAMP) DESC NULLS LAST, _ingested_at DESC
    ) AS _rn
    FROM {source} s
    WHERE id_contrato IS NOT NULL
  ) t
  WHERE _rn = 1
),
typed AS (
  SELECT
    {text_sel},
    {date_sel},
    {money_sel},
    {int_sel},
    {_document("documento_proveedor")} AS _doc,
    {clean_text("proveedor_adjudicado")} AS _prov_nombre,
    urlproceso.url AS url_proceso,
    {lineage_sel}
  FROM latest
),
prov AS (
  SELECT
    typed.*,
    {normalize_modalidad("modalidad_de_contratacion")} AS modalidad_normalizada,
    CASE WHEN tipodocproveedor IS NULL OR _doc IS NULL OR _doc = '' THEN 'desconocido'
         WHEN upper(tipodocproveedor) = 'NIT' THEN 'juridica'
         ELSE 'natural' END AS proveedor_tipo_persona,
    cfg.salt AS _salt
  FROM typed CROSS JOIN {cfg_relation} cfg
),
shaped AS (
  SELECT
    prov.*,
    CASE WHEN proveedor_tipo_persona = 'desconocido' THEN NULL
         WHEN proveedor_tipo_persona = 'juridica' THEN _doc
         ELSE {hash_fn("concat(_salt, _doc)")} END AS proveedor_id,
    CASE WHEN proveedor_tipo_persona = 'juridica' THEN _prov_nombre END AS proveedor_nombre
  FROM prov
)
SELECT
  {business_sel},
  coalesce(fecha_de_fin_del_contrato < fecha_de_inicio_del_contrato, false)
    AS dq_fechas_invertidas,
  coalesce(valor_pagado > valor_del_contrato, false) AS dq_pagado_mayor_valor,
  concat_ws(',',
    CASE WHEN valor_del_contrato IS NULL THEN 'valor_nulo' END,
    CASE WHEN valor_del_contrato <= 0 THEN 'valor_no_positivo' END,
    CASE WHEN fecha_de_firma IS NULL THEN 'sin_fecha_de_firma' END,
    CASE WHEN fecha_de_firma > {now_expr} + INTERVAL 1 DAY THEN 'firma_futura' END,
    CASE WHEN proveedor_id IS NULL THEN 'sin_proveedor' END
  ) AS motivos_rechazo,
  {lineage_sel},
  {row_hash} AS _row_hash
FROM shaped
""".strip()

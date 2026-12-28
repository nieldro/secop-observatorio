# ADR 0005 — Reglas de calidad, cuarentena y fusión

**Estado:** aceptada

## Reglas duras (el registro va a cuarentena y no entra a silver)
| Motivo | Condición | Por qué |
|---|---|---|
| `valor_nulo` | `valor_del_contrato` no se puede leer como número | Sin valor no hay análisis |
| `valor_no_positivo` | `valor_del_contrato <= 0` | ~44.500 contratos (medido 28-dic-2026) |
| `sin_fecha_de_firma` | fecha nula o ilegible | ≥65.064 (medido solo entre los que no tienen `ultima_actualizacion`) |
| `firma_futura` | firma posterior a mañana | Error de captura; no se halló ninguna posterior a 2026 |
| `sin_proveedor` | sin documento de proveedor (o «No Definido») | ~15.800 contratos; imposibilita medir concentración |

## Señales blandas (pasan a silver, marcadas)
`dq_fechas_invertidas` (fin antes que inicio; ~670) y `dq_pagado_mayor_valor`. Se marcan en
lugar de rechazar porque el contrato existe y sirve para otros análisis; el analista decide.

## Cuarentena
`contratos_cuarentena` conserva el registro ya limpio y tipado, con `motivos_rechazo` (lista
separada por comas). **No** guarda el registro crudo, porque contendría datos personales (ADR 0004).

## Fusión (`MERGE INTO`)
- Clave: `id_contrato`. Dentro de un lote se toma la versión con mayor `ultima_actualizacion`
  (los nulos pierden) y, en empate, la ingerida más tarde.
- Se actualiza solo si el dato entrante es **más reciente** (`_ingested_at`) **y** distinto
  (`_row_hash`): reprocesar un lote antiguo no pisa datos nuevos ni reescribe filas iguales.
- Un contrato nunca vive a la vez en silver y en cuarentena: si deja de cumplir las reglas sale
  de silver; si empieza a cumplirlas, sale de cuarentena.
- Cada lote procesado se registra en `lotes_procesados` con `(batch_id, ingested_at)`.
  Un lote reemplazado en bronze (mismo `batch_id`, nueva `ingested_at`) se vuelve a procesar.

## Pruebas
El SQL de limpieza y reglas es portable (Spark SQL y DuckDB) y se prueba en CI con DuckDB.
El notebook añade verificaciones de integridad sobre las tablas reales.

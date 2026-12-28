# ADR 0001 — Plataforma y herramientas

**Estado:** aceptada (provisional hasta validar el acceso de red de Databricks Free Edition)

## Contexto
El proyecto debe costar cero y demostrar prácticas reales de ingeniería de datos: ingesta
incremental, arquitectura medallón, modelado dimensional, orquestación, calidad de datos y CI.

## Decisión
- **Extracción:** Python (`requests` + `tenacity`), fuera de la plataforma de cómputo.
- **Almacenamiento y cómputo:** Databricks Free Edition (Delta Lake, Unity Catalog, serverless).
- **Transformación gold:** dbt con `dbt-databricks`; la lógica queda en SQL portable.
- **Orquestación:** Airflow en Docker (o Lakeflow Jobs si la API de Databricks no es accesible).
- **CI:** GitHub Actions (ruff, mypy, pytest y luego dbt test).

## Dónde corre la extracción
La Free Edition restringe la salida a internet a una lista de dominios de confianza. Se verificó
(28-dic-2026) con una llamada desde un notebook serverless: `datos.gov.co` **sí** es alcanzable
(HTTP 200). Por eso la extracción corre dentro de Databricks, reutilizando el paquete Python del
repositorio (Git folder), y deja los archivos crudos en un Volume (zona *landing*) antes de
cargarlos a Delta. Conservar el landing permite reprocesar sin volver a llamar a la API.

## Alternativa descartada
DuckDB + `dbt-duckdb` en local: más simple, pero no demuestra Delta Lake ni Spark SQL,
que son lo que piden las ofertas.

## Consecuencias
La capa de transformación es portable; cambiar de plataforma no obliga a reescribir el modelo.

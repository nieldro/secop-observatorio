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

## Por qué la extracción corre fuera de Databricks
La Free Edition restringe la salida a internet a una lista de dominios de confianza, así que no
se puede asumir que `datos.gov.co` sea alcanzable desde un notebook. Separar "extraer" de
"transformar" lo evita y es un patrón común: la extracción deja archivos crudos en un Volume
y Databricks los lee desde ahí.

## Alternativa descartada
DuckDB + `dbt-duckdb` en local: más simple, pero no demuestra Delta Lake ni Spark SQL,
que son lo que piden las ofertas.

## Consecuencias
La capa de transformación es portable; cambiar de plataforma no obliga a reescribir el modelo.

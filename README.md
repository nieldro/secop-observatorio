# Observatorio de contratación pública (SECOP II)

Pipeline de datos de extremo a extremo sobre los contratos del Estado colombiano
([SECOP II – Contratos Electrónicos](https://www.datos.gov.co/d/jbjy-vk9h), datos abiertos).
Construido con herramientas gratuitas y con foco en prácticas de ingeniería: ingesta
incremental idempotente, arquitectura medallón, calidad de datos y CI.

> **Estado:** en construcción. Fase 1 (ingesta a bronze) lista; el resto está en el plan.

## Arquitectura

```mermaid
flowchart LR
    A[API Socrata<br/>datos.gov.co] -->|incremental,<br/>marca de agua| B[Extractor Python]
    B -->|JSONL.gz crudo| C[(Bronze<br/>Volume / Delta)]
    C -->|MERGE INTO,<br/>reglas de calidad| D[(Silver)]
    D -->|rechazados| Q[(Cuarentena)]
    D -->|dbt| E[(Gold<br/>modelo estrella)]
    E --> F[Análisis y dashboard]
    G[Airflow] -.orquesta.-> B
    G -.orquesta.-> D
    G -.orquesta.-> E
```

## Plan

- [x] **Fase 1** — Extractor incremental con reintentos, paginación estable e idempotencia
- [x] **Fase 2a** — Bronze en Delta (Databricks), idempotente, con dos flujos de ingesta
- [~] **Fase 2b** — Silver: tipos, `MERGE INTO`, cuarentena, datos personales (código listo; falta
  validarlo en Databricks) — pendiente: SCD tipo 2 de proveedores
- [ ] **Fase 3** — Gold con dbt: modelo estrella, pruebas y documentación
- [ ] **Fase 4** — Orquestación con Airflow en Docker (reintentos y backfills)
- [ ] **Fase 5** — Análisis (HHI, directa vs licitación, valores atípicos), dashboard, CI de dbt

## Ejecutarlo en Databricks (Free Edition)

1. **Workspace → Create → Git folder**, pega la URL de este repositorio.
2. Abre `notebooks/01_bronze_ingest.py`, elige cómputo *Serverless* y ejecuta las celdas.
3. El resultado queda en la tabla `workspace.secop_bronze.contratos_raw`.

## Decisiones de diseño

Cada decisión importante queda documentada en [`docs/adr`](docs/adr).

## Cómo ejecutarlo

Requisitos: Python 3.11+ y [uv](https://docs.astral.sh/uv/).

```bash
uv sync
cp .env.example .env        # y completa las credenciales gratuitas de datos.gov.co
uv run --env-file .env secop-ingest --since 2025-01-01 --max-pages 1   # prueba rápida
uv run pytest
```

La ingesta guarda los datos en `data/bronze/` y la marca de agua en `state/watermark.json`
(ambos fuera de git).

## Calidad del código

`ruff` (lint y formato), `mypy --strict` y `pytest` corren en cada push mediante GitHub Actions.

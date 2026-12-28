# ADR 0002 — Marca de agua inclusiva sobre `ultima_actualizacion`

**Estado:** aceptada

## Contexto
Los contratos de SECOP II se modifican después de publicados (valores, estados, adiciones).
Una marca de agua sobre `fecha_de_firma` perdería esas modificaciones.

## Decisión
- La marca de agua es el máximo `ultima_actualizacion` visto.
- El filtro es **inclusivo** (`>=`): cada corrida relee el último valor.
- El orden de paginación es `(ultima_actualizacion, id_contrato)` para que `$offset` sea estable.
- La marca solo avanza cuando todas las páginas del lote se escribieron correctamente.
- El lote vive en un directorio derivado de `since`; reejecutarlo lo reemplaza (idempotencia).

## Consecuencias
- Hay filas repetidas entre corridas. Es intencional: la capa silver las deduplica con
  `MERGE INTO` por `id_contrato`, tomando la versión con mayor `ultima_actualizacion`.
- Una corrida interrumpida o truncada con `--max-pages` no pierde datos.
- Riesgo conocido: registros sin `ultima_actualizacion` quedan fuera del filtro. Se midió:
  son el 34,7 % del dataset. Se resuelve con un segundo flujo en el
  [ADR 0003](0003-dos-flujos-de-ingesta.md).

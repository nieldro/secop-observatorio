# ADR 0003 — Dos flujos de ingesta según la señal de cambio

**Estado:** aceptada (reemplaza la limitación abierta del ADR 0002)

## Contexto
Se midió el dataset completo el 28-dic-2026 (5.781.707 filas):

| Hecho | Valor |
|---|---|
| Filas sin `ultima_actualizacion` | **2.004.045 (34,7 %)** |
| De ellas, firmadas en 2026 | 596.660 (no son solo contratos antiguos) |
| De ellas, sin `fecha_de_firma` tampoco | 65.064 |
| `:updated_at` (campo de sistema de Socrata) | idéntico en todas las filas (`2026-12-27T08:40:19.385Z`) |
| `id_contrato` nulo | 0 |

Un solo filtro por `ultima_actualizacion` habría dejado fuera un tercio del dataset sin avisar.
`:updated_at` no sirve como alternativa: Socrata republica el dataset completo en cada
actualización, así que la plataforma no ofrece una señal de cambios por fila.

## Decisión
Dos flujos independientes, cada uno con su marca de agua y su propio estado:

1. **`updated`** — filas con `ultima_actualizacion`; se filtra por esa columna (inclusivo).
2. **`undated`** — filas con `ultima_actualizacion IS NULL`; se filtra por `fecha_de_firma`
   y se **relee una ventana de 90 días** hacia atrás en cada corrida.

Además, el flujo `undated` se recarga completo de forma periódica (carga sin `since`), lo que
también captura las ~65 mil filas sin fecha de firma, que el filtro incremental no puede ver.

## Consecuencias
- Un contrato `undated` modificado después de 90 días de su firma solo se detecta en la
  recarga completa. La ventana de 90 días es una hipótesis: se validará comparando dos
  recargas completas y midiendo cuántos cambios caen fuera de la ventana.
- Como Socrata republica todo, un contrato eliminado en la fuente no aparece como cambio;
  solo se vería comparando recargas completas.
- Ambos flujos pueden traer la misma fila en corridas distintas; silver deduplica por
  `id_contrato` con `MERGE INTO`.
- La marca de agua es monótona: un reproceso con `--since` no la hace retroceder.

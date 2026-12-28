# ADR 0004 — Minimización de datos personales en silver

**Estado:** aceptada (revisable)

## Contexto
SECOP II es información pública por mandato legal, pero el dataset contiene datos personales
en volumen: el **84 % de los contratos** (4,87 M de 5,78 M) tiene como proveedor a una persona
natural identificada con cédula, además de datos bancarios y de funcionarios (representante
legal, ordenador del gasto, supervisor, ordenador de pago). Que un dato sea público no
significa que deba replicarse sin necesidad.

## Decisión
1. **No se llevan a silver**: banco, tipo y número de cuenta; nombre, documento y demás datos
   del representante legal, ordenador del gasto, supervisor y ordenador de pago.
2. **Proveedor persona jurídica (NIT):** se conserva el NIT y el nombre.
3. **Proveedor persona natural (cualquier otro tipo de documento):** se conserva solo un
   **seudónimo** `sha256(sal || documento)` y se descarta el nombre. Permite medir concentración
   y contar contratos por proveedor sin identificar a la persona.
4. El documento se normaliza antes de seudonimizar (sin puntos, guiones ni espacios) para que
   el mismo documento produzca siempre el mismo seudónimo.
5. Bronze conserva el dato crudo (es el archivo de lo recibido) y queda en un esquema privado
   del espacio de trabajo; los análisis y la capa gold leen solo silver.

## Límites que se reconocen
- La sal vive en una tabla del mismo espacio de trabajo. Quien tenga acceso a ella y a la
  tabla puede reidentificar por fuerza bruta (las cédulas tienen poco espacio de búsqueda).
  Es seudonimización, **no anonimización**.
- Un seudónimo estable permite seguir a una persona entre contratos; es el propósito, pero
  es también un riesgo de reidentificación por combinación con otros campos (entidad, fechas).
- Para publicar resultados se agregará por entidad o por proveedor jurídico, nunca por persona.

## Alternativa descartada
Descartar por completo a las personas naturales: simplifica, pero elimina el 84 % de los
contratos del análisis de concentración y de modalidades.

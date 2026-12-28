"""Orquestación de una corrida de ingesta incremental hacia bronze.

El dataset tiene dos poblaciones con señales de cambio distintas (ver ADR 0003), así que
se ingiere en dos *flujos* independientes, cada uno con su propia marca de agua.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from secop_observatorio.bronze import write_page
from secop_observatorio.socrata import SocrataClient
from secop_observatorio.state import load_watermark, save_watermark

DEFAULT_DATASET = "jbjy-vk9h"  # SECOP II - Contratos Electrónicos
ID_COLUMN = "id_contrato"


@dataclass(frozen=True)
class Stream:
    """Un flujo de ingesta: qué filas cubre y con qué columna se mide su avance."""

    name: str
    watermark_column: str
    base_where: str | None = None
    lookback_days: int = 0  # ventana de relectura hacia atrás desde la marca de agua


# Filas con fecha de última actualización: la propia columna es la señal de cambio.
UPDATED = Stream("updated", "ultima_actualizacion")
# Filas SIN esa fecha (~35 %): no hay señal de cambio; se usa la fecha de firma y se relee
# una ventana de 90 días para capturar modificaciones recientes.
UNDATED = Stream(
    "undated", "fecha_de_firma", base_where="ultima_actualizacion IS NULL", lookback_days=90
)
STREAMS = {s.name: s for s in (UPDATED, UNDATED)}


@dataclass(frozen=True)
class RunResult:
    pages: int
    rows: int
    watermark: str | None
    files: tuple[Path, ...]
    batch_id: str
    batch_dir: Path


def validate_since(value: str) -> str:
    """Rechaza todo lo que no sea una fecha ISO: el valor termina dentro de una consulta SoQL."""
    datetime.fromisoformat(value)
    return value


def build_where(stream: Stream, start: str | None) -> str | None:
    parts = [stream.base_where] if stream.base_where else []
    if start is not None:
        parts.append(f"{stream.watermark_column} >= '{start}'")
    return " AND ".join(parts) or None


def _start_from(stream: Stream, stored: str | None) -> str | None:
    if stored is None:
        return None
    if stream.lookback_days:
        shifted = datetime.fromisoformat(stored) - timedelta(days=stream.lookback_days)
        return shifted.isoformat(timespec="milliseconds")
    return stored


def run_ingestion(
    client: SocrataClient,
    *,
    bronze_dir: Path,
    state_path: Path,
    stream: Stream = UPDATED,
    dataset_id: str = DEFAULT_DATASET,
    since: str | None = None,
    max_pages: int | None = None,
    now: datetime | None = None,
) -> RunResult:
    """Descarga las filas nuevas o modificadas de un flujo y las deja en bronze.

    Garantías:
    - Idempotente: el directorio del lote depende solo de (flujo, ``since``); reejecutarlo lo
      reemplaza.
    - Atómico: la marca de agua solo avanza cuando TODAS las páginas se escribieron bien.
    - Monótono: la marca nunca retrocede, aunque se use ``since`` para un reproceso.
    - Truncar con ``max_pages`` es seguro: el filtro es inclusivo (``>=``), así que la
      siguiente corrida relee las filas del último valor y no se pierde nada.
    """
    stored = load_watermark(state_path)
    start = validate_since(since) if since else _start_from(stream, stored)
    since_label = start.replace(":", "-") if start else "full"
    batch_id = f"{dataset_id}:{stream.name}:{since_label}"
    batch_dir = bronze_dir / dataset_id / f"stream={stream.name}" / f"since={since_label}"
    ingested_at = (now or datetime.now(UTC)).isoformat()

    if batch_dir.exists():
        shutil.rmtree(batch_dir)

    files: list[Path] = []
    rows = 0
    max_seen: str | None = stored
    pages = client.iter_pages(
        where=build_where(stream, start),
        order_by=f"{stream.watermark_column} ASC, {ID_COLUMN} ASC",
    )
    for page_number, page in enumerate(pages, start=1):
        files.append(
            write_page(
                page,
                directory=batch_dir,
                page_number=page_number,
                batch_id=batch_id,
                source=dataset_id,
                ingested_at=ingested_at,
            )
        )
        rows += len(page)
        for row in page:
            value = row.get(stream.watermark_column)
            if isinstance(value, str) and (max_seen is None or value > max_seen):
                max_seen = value
        if max_pages is not None and page_number >= max_pages:
            break

    if max_seen is not None and max_seen != stored:
        save_watermark(state_path, max_seen)
    return RunResult(
        pages=len(files),
        rows=rows,
        watermark=max_seen,
        files=tuple(files),
        batch_id=batch_id,
        batch_dir=batch_dir,
    )

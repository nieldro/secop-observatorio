"""Orquestación de una corrida de ingesta incremental hacia bronze."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from secop_observatorio.bronze import write_page
from secop_observatorio.socrata import SocrataClient
from secop_observatorio.state import load_watermark, save_watermark

DEFAULT_DATASET = "jbjy-vk9h"  # SECOP II - Contratos Electrónicos
WATERMARK_COLUMN = "ultima_actualizacion"
ID_COLUMN = "id_contrato"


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


def run_ingestion(
    client: SocrataClient,
    *,
    bronze_dir: Path,
    state_path: Path,
    dataset_id: str = DEFAULT_DATASET,
    since: str | None = None,
    max_pages: int | None = None,
    now: datetime | None = None,
) -> RunResult:
    """Descarga las filas nuevas o modificadas desde la marca de agua y las deja en bronze.

    Garantías:
    - Idempotente: el directorio del lote depende solo de ``since``; reejecutar lo reemplaza.
    - Atómico: la marca de agua solo avanza cuando TODAS las páginas se escribieron bien.
    - Truncar con ``max_pages`` es seguro: el filtro es inclusivo (``>=``), así que la
      siguiente corrida relee las filas del último valor y no se pierde nada.
    """
    effective_since = validate_since(since) if since else load_watermark(state_path)
    since_label = effective_since.replace(":", "-") if effective_since else "full"
    batch_id = f"{dataset_id}:{since_label}"
    batch_dir = bronze_dir / dataset_id / f"since={since_label}"
    ingested_at = (now or datetime.now(UTC)).isoformat()

    if batch_dir.exists():
        shutil.rmtree(batch_dir)

    files: list[Path] = []
    rows = 0
    max_seen: str | None = effective_since
    for page_number, page in enumerate(
        client.iter_pages(
            watermark_column=WATERMARK_COLUMN, id_column=ID_COLUMN, since=effective_since
        ),
        start=1,
    ):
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
            value = row.get(WATERMARK_COLUMN)
            if isinstance(value, str) and (max_seen is None or value > max_seen):
                max_seen = value
        if max_pages is not None and page_number >= max_pages:
            break

    if max_seen is not None and max_seen != effective_since:
        save_watermark(state_path, max_seen)
    return RunResult(
        pages=len(files),
        rows=rows,
        watermark=max_seen,
        files=tuple(files),
        batch_id=batch_id,
        batch_dir=batch_dir,
    )

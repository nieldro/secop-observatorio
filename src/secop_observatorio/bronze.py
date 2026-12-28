"""Escritura de la capa bronze: los datos tal cual llegan, más metadatos de linaje."""

from __future__ import annotations

import gzip
import json
import os
from pathlib import Path
from typing import Any


def write_page(
    rows: list[dict[str, Any]],
    *,
    directory: Path,
    page_number: int,
    batch_id: str,
    source: str,
    ingested_at: str,
) -> Path:
    """Escribe una página como JSONL gzip de forma atómica y determinista.

    El nombre depende solo de ``page_number``: reejecutar el mismo lote sobrescribe el mismo
    archivo (idempotencia a nivel de archivo).
    """
    directory.mkdir(parents=True, exist_ok=True)
    final = directory / f"page-{page_number:06d}.jsonl.gz"
    tmp = final.with_suffix(final.suffix + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        for row in rows:
            record = {
                **row,
                "_source": source,
                "_batch_id": batch_id,
                "_ingested_at": ingested_at,
            }
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    os.replace(tmp, final)
    return final

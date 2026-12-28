"""Estado de la ingesta (marca de agua) con escritura atómica."""

from __future__ import annotations

import json
import os
from pathlib import Path


def load_watermark(path: Path) -> str | None:
    if not path.exists():
        return None
    value = json.loads(path.read_text(encoding="utf-8")).get("watermark")
    return value if isinstance(value, str) else None


def save_watermark(path: Path, watermark: str) -> None:
    """Escribe a un temporal y renombra: un fallo a medias nunca deja el estado corrupto."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps({"watermark": watermark}), encoding="utf-8")
    os.replace(tmp, path)

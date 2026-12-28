"""Línea de comandos: ``uv run secop-ingest``."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from secop_observatorio.pipeline import DEFAULT_DATASET, run_ingestion
from secop_observatorio.socrata import SocrataClient


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingesta incremental SECOP II hacia bronze.")
    parser.add_argument("--dataset", default=DEFAULT_DATASET, help="ID del dataset en Socrata")
    parser.add_argument(
        "--since", help="Fecha ISO de inicio (p. ej. 2025-01-01). Por defecto, la marca de agua."
    )
    parser.add_argument("--max-pages", type=int, help="Límite de páginas (pruebas rápidas)")
    parser.add_argument("--page-size", type=int, default=50_000)
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--state-path", type=Path, default=Path("state/watermark.json"))
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = SocrataClient(args.dataset, page_size=args.page_size)
    result = run_ingestion(
        client,
        bronze_dir=args.bronze_dir,
        state_path=args.state_path,
        dataset_id=args.dataset,
        since=args.since,
        max_pages=args.max_pages,
    )
    logging.info(
        "Listo: %d páginas, %d filas, marca de agua=%s", result.pages, result.rows, result.watermark
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

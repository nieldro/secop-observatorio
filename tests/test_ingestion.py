from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import responses
from tenacity import wait_none

from secop_observatorio.pipeline import (
    UNDATED,
    UPDATED,
    build_where,
    run_ingestion,
    validate_since,
)
from secop_observatorio.socrata import BASE_URL, SocrataClient, TransientError
from secop_observatorio.state import load_watermark, save_watermark

DATASET = "jbjy-vk9h"
URL = f"{BASE_URL}/{DATASET}.json"
FIXED_NOW = datetime(2026, 1, 1, tzinfo=UTC)
ORDER = "ultima_actualizacion ASC, id_contrato ASC"


def make_client(page_size: int = 2, **kwargs: Any) -> SocrataClient:
    return SocrataClient(DATASET, app_token="t", page_size=page_size, wait=wait_none(), **kwargs)


def pages_of(client: SocrataClient) -> list[list[dict[str, Any]]]:
    return list(client.iter_pages(where=None, order_by=ORDER))


def row(contract: str, updated: str) -> dict[str, str]:
    return {"id_contrato": contract, "ultima_actualizacion": updated}


def undated_row(contract: str, signed: str) -> dict[str, str]:
    return {"id_contrato": contract, "fecha_de_firma": signed}


def read_rows(path: Path) -> list[dict[str, str]]:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def query_of(call_index: int) -> dict[str, list[str]]:
    return parse_qs(urlparse(responses.calls[call_index].request.url or "").query)


@responses.activate
def test_paginates_until_short_page() -> None:
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01"), row("B", "2025-01-02")])
    responses.add(responses.GET, URL, json=[row("C", "2025-01-03")])
    assert [len(p) for p in pages_of(make_client())] == [2, 1]
    assert query_of(0)["$offset"] == ["0"]
    assert query_of(1)["$offset"] == ["2"]
    assert query_of(1)["$order"] == [ORDER]


@responses.activate
def test_sends_basic_auth_when_api_key_is_given() -> None:
    responses.add(responses.GET, URL, json=[])
    client = SocrataClient(DATASET, api_key_id="id", api_key_secret="secreto", wait=wait_none())
    pages_of(client)
    # "aWQ6c2VjcmV0bw==" es base64("id:secreto")
    assert responses.calls[0].request.headers["Authorization"] == "Basic aWQ6c2VjcmV0bw=="


@responses.activate
def test_retries_on_429_then_succeeds() -> None:
    responses.add(responses.GET, URL, status=429)
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01")])
    assert len(pages_of(make_client())) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_gives_up_after_max_attempts() -> None:
    responses.add(responses.GET, URL, status=503)
    with pytest.raises(TransientError):
        pages_of(make_client(max_attempts=3))
    assert len(responses.calls) == 3


@responses.activate
def test_client_error_is_not_retried() -> None:
    responses.add(responses.GET, URL, status=400)
    with pytest.raises(requests.HTTPError):
        pages_of(make_client())
    assert len(responses.calls) == 1


@responses.activate
def test_run_writes_bronze_with_lineage_and_advances_watermark(tmp_path: Path) -> None:
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01"), row("B", "2025-01-05")])
    responses.add(responses.GET, URL, json=[row("C", "2025-01-09")])
    state = tmp_path / "state.json"
    result = run_ingestion(
        make_client(), bronze_dir=tmp_path / "bronze", state_path=state, now=FIXED_NOW
    )
    assert (result.pages, result.rows, result.watermark) == (2, 3, "2025-01-09")
    assert load_watermark(state) == "2025-01-09"
    assert result.batch_id == f"{DATASET}:updated:full"
    assert result.batch_dir == tmp_path / "bronze" / DATASET / "stream=updated" / "since=full"
    first = read_rows(result.files[0])
    assert first[0]["_source"] == DATASET
    assert first[0]["_batch_id"] == result.batch_id
    assert first[0]["_ingested_at"] == FIXED_NOW.isoformat()
    assert first[0]["id_contrato"] == "A"


@responses.activate
def test_rerun_is_idempotent(tmp_path: Path) -> None:
    for _ in range(2):
        responses.add(responses.GET, URL, json=[row("A", "2025-01-01")])
    kwargs: dict[str, Any] = {
        "bronze_dir": tmp_path / "bronze",
        "state_path": tmp_path / "s.json",
        "now": FIXED_NOW,
    }
    first = run_ingestion(make_client(), since="2025-01-01", **kwargs)
    second = run_ingestion(make_client(), since="2025-01-01", **kwargs)
    assert first.files == second.files
    assert read_rows(second.files[0]) == read_rows(first.files[0])
    assert len(list((tmp_path / "bronze").rglob("*.jsonl.gz"))) == 1


@responses.activate
def test_watermark_not_advanced_when_run_fails(tmp_path: Path) -> None:
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01"), row("B", "2025-01-02")])
    responses.add(responses.GET, URL, status=500)
    state = tmp_path / "state.json"
    with pytest.raises(TransientError):
        run_ingestion(
            make_client(max_attempts=2),
            bronze_dir=tmp_path / "bronze",
            state_path=state,
            now=FIXED_NOW,
        )
    assert load_watermark(state) is None


@responses.activate
def test_watermark_never_moves_backwards_on_reprocess(tmp_path: Path) -> None:
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01")])
    state = tmp_path / "state.json"
    save_watermark(state, "2026-06-01")
    run_ingestion(
        make_client(),
        bronze_dir=tmp_path / "bronze",
        state_path=state,
        since="2025-01-01",
        now=FIXED_NOW,
    )
    assert load_watermark(state) == "2026-06-01"


@responses.activate
def test_undated_stream_filters_nulls_and_rereads_a_lookback_window(tmp_path: Path) -> None:
    responses.add(responses.GET, URL, json=[undated_row("X", "2026-03-15T10:00:00.000")])
    state = tmp_path / "state.json"
    save_watermark(state, "2026-03-31T00:00:00.000")
    result = run_ingestion(
        make_client(),
        bronze_dir=tmp_path / "bronze",
        state_path=state,
        stream=UNDATED,
        now=FIXED_NOW,
    )
    where = query_of(0)["$where"][0]
    assert "ultima_actualizacion IS NULL" in where
    # 90 días antes de 2026-03-31 es 2025-12-31
    assert "fecha_de_firma >= '2025-12-31T00:00:00.000'" in where
    assert query_of(0)["$order"] == ["fecha_de_firma ASC, id_contrato ASC"]
    assert result.batch_id == f"{DATASET}:undated:2025-12-31T00-00-00.000"


def test_build_where_combines_base_filter_and_watermark() -> None:
    assert build_where(UPDATED, None) is None
    assert build_where(UPDATED, "2025-01-01") == "ultima_actualizacion >= '2025-01-01'"
    assert build_where(UNDATED, None) == "ultima_actualizacion IS NULL"
    assert (
        build_where(UNDATED, "2025-01-01")
        == "ultima_actualizacion IS NULL AND fecha_de_firma >= '2025-01-01'"
    )


@pytest.mark.parametrize("bad", ["2025-01-01' OR 1=1 --", "ayer", ""])
def test_since_must_be_an_iso_date(bad: str) -> None:
    with pytest.raises(ValueError):
        validate_since(bad)

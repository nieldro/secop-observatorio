from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import requests
import responses
from tenacity import wait_none

from secop_observatorio.pipeline import run_ingestion, validate_since
from secop_observatorio.socrata import BASE_URL, SocrataClient, TransientError
from secop_observatorio.state import load_watermark

DATASET = "jbjy-vk9h"
URL = f"{BASE_URL}/{DATASET}.json"
FIXED_NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_client(page_size: int = 2, **kwargs: object) -> SocrataClient:
    return SocrataClient(DATASET, app_token="t", page_size=page_size, wait=wait_none(), **kwargs)  # type: ignore[arg-type]


def row(contract: str, updated: str) -> dict[str, str]:
    return {"id_contrato": contract, "ultima_actualizacion": updated}


def read_rows(path: Path) -> list[dict[str, str]]:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


@responses.activate
def test_paginates_until_short_page() -> None:
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01"), row("B", "2025-01-02")])
    responses.add(responses.GET, URL, json=[row("C", "2025-01-03")])
    pages = list(
        make_client().iter_pages(
            watermark_column="ultima_actualizacion", id_column="id_contrato", since=None
        )
    )
    assert [len(p) for p in pages] == [2, 1]
    assert "%24offset=2" in responses.calls[1].request.url or "$offset=2" in (
        responses.calls[1].request.url or ""
    )


@responses.activate
def test_sends_basic_auth_when_api_key_is_given() -> None:
    responses.add(responses.GET, URL, json=[])
    client = SocrataClient(DATASET, api_key_id="id", api_key_secret="secreto", wait=wait_none())
    list(
        client.iter_pages(
            watermark_column="ultima_actualizacion", id_column="id_contrato", since=None
        )
    )
    # "aWQ6c2VjcmV0bw==" es base64("id:secreto")
    assert responses.calls[0].request.headers["Authorization"] == "Basic aWQ6c2VjcmV0bw=="


@responses.activate
def test_retries_on_429_then_succeeds() -> None:
    responses.add(responses.GET, URL, status=429)
    responses.add(responses.GET, URL, json=[row("A", "2025-01-01")])
    pages = list(
        make_client().iter_pages(
            watermark_column="ultima_actualizacion", id_column="id_contrato", since=None
        )
    )
    assert len(pages) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_gives_up_after_max_attempts() -> None:
    responses.add(responses.GET, URL, status=503)
    client = make_client(max_attempts=3)
    with pytest.raises(TransientError):
        list(
            client.iter_pages(
                watermark_column="ultima_actualizacion", id_column="id_contrato", since=None
            )
        )
    assert len(responses.calls) == 3


@responses.activate
def test_client_error_is_not_retried() -> None:
    responses.add(responses.GET, URL, status=400)
    with pytest.raises(requests.HTTPError):
        list(
            make_client().iter_pages(
                watermark_column="ultima_actualizacion", id_column="id_contrato", since=None
            )
        )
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
    assert result.batch_id == f"{DATASET}:full"
    assert result.batch_dir == tmp_path / "bronze" / DATASET / "since=full"
    first = read_rows(result.files[0])
    assert first[0]["_source"] == DATASET
    assert first[0]["_ingested_at"] == FIXED_NOW.isoformat()
    assert first[0]["id_contrato"] == "A"


@responses.activate
def test_rerun_is_idempotent(tmp_path: Path) -> None:
    for _ in range(2):
        responses.add(responses.GET, URL, json=[row("A", "2025-01-01")])
    kwargs = {
        "bronze_dir": tmp_path / "bronze",
        "state_path": tmp_path / "s.json",
        "now": FIXED_NOW,
    }
    first = run_ingestion(make_client(), since="2025-01-01", **kwargs)  # type: ignore[arg-type]
    second = run_ingestion(make_client(), since="2025-01-01", **kwargs)  # type: ignore[arg-type]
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


@pytest.mark.parametrize("bad", ["2025-01-01' OR 1=1 --", "ayer", ""])
def test_since_must_be_an_iso_date(bad: str) -> None:
    with pytest.raises(ValueError):
        validate_since(bad)

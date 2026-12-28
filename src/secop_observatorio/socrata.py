"""Cliente mínimo y resistente para la API Socrata (SODA) de datos.gov.co.

Decisiones:
- Reintentos con espera exponencial y jitter ante 429, 5xx y fallos de red.
- Paginación estable: orden determinista por (columna de marca de agua, id) para que
  ``$offset`` no salte ni repita filas entre páginas.
- Filtro ``>=`` (inclusivo) sobre la marca de agua: se relee el último valor a propósito;
  la deduplicación posterior (MERGE en silver) hace que el solapamiento sea inofensivo.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import requests
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_random_exponential
from tenacity.wait import wait_base

BASE_URL = "https://www.datos.gov.co/resource"


class TransientError(Exception):
    """Error que vale la pena reintentar (429, 5xx, red)."""


class SocrataClient:
    def __init__(
        self,
        dataset_id: str,
        *,
        app_token: str | None = None,
        api_key_id: str | None = None,
        api_key_secret: str | None = None,
        base_url: str = BASE_URL,
        page_size: int = 50_000,
        timeout: float = 120.0,
        max_attempts: int = 6,
        wait: wait_base | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.dataset_id = dataset_id
        self.page_size = page_size
        self.timeout = timeout
        self._url = f"{base_url}/{dataset_id}.json"
        self._session = session or requests.Session()
        # Credenciales: par API Key (autenticación básica) y/o App Token. Ambos son opcionales,
        # pero sin ninguno la API limita el ritmo con 429 casi de inmediato.
        key_id = api_key_id if api_key_id is not None else os.environ.get("SOCRATA_API_KEY_ID")
        key_secret = (
            api_key_secret
            if api_key_secret is not None
            else os.environ.get("SOCRATA_API_KEY_SECRET")
        )
        if key_id and key_secret:
            self._session.auth = (key_id, key_secret)
        token = app_token if app_token is not None else os.environ.get("SOCRATA_APP_TOKEN")
        if token:
            self._session.headers["X-App-Token"] = token
        self._retrying = Retrying(
            retry=retry_if_exception_type(TransientError),
            stop=stop_after_attempt(max_attempts),
            wait=wait or wait_random_exponential(multiplier=2, max=60),
            reraise=True,
        )

    def _request(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        try:
            response = self._session.get(self._url, params=params, timeout=self.timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            raise TransientError(str(exc)) from exc
        if response.status_code == 429 or response.status_code >= 500:
            raise TransientError(f"HTTP {response.status_code}")
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, list):
            raise ValueError(f"Respuesta inesperada de Socrata: {type(data).__name__}")
        return data

    def iter_pages(
        self, *, watermark_column: str, id_column: str, since: str | None
    ) -> Iterator[list[dict[str, Any]]]:
        """Entrega páginas de filas con ``watermark_column >= since``, en orden estable."""
        offset = 0
        while True:
            params: dict[str, Any] = {
                "$order": f"{watermark_column} ASC, {id_column} ASC",
                "$limit": self.page_size,
                "$offset": offset,
            }
            if since is not None:
                params["$where"] = f"{watermark_column} >= '{since}'"
            page = self._retrying(self._request, params)
            if not page:
                return
            yield page
            if len(page) < self.page_size:
                return
            offset += self.page_size

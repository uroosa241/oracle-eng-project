"""Reusable HTTP client with retries and timeouts."""

from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def build_session() -> requests.Session:
    retry = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )

    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "oracle-eng-project/0.1"

    return session


def get_json(
    session: requests.Session,
    url: str,
    params: dict | None = None,
) -> dict:
    response = session.get(
        url,
        params=params,
        timeout=(10, 60),
    )
    response.raise_for_status()

    return response.json()

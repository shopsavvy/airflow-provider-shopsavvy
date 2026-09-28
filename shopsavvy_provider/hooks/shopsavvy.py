"""
ShopSavvyHook — Airflow connection management for the ShopSavvy Data API.

Configure via Airflow UI (Admin > Connections):
  - Conn Id:   shopsavvy_default  (or any name you prefer)
  - Conn Type: shopsavvy
  - Host:      https://api.shopsavvy.com/v1   (optional; uses default if blank)
  - Password:  <your ShopSavvy API key>

The hook also reads SHOPSAVVY_API_KEY from the environment as a fallback
when no Airflow connection is configured.
"""

import os
from typing import Any, Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow.exceptions import AirflowNotFoundException

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2.x
    from airflow.hooks.base import BaseHook


DEFAULT_API_BASE_URL = "https://api.shopsavvy.com/v1"
DEFAULT_CONN_ID = "shopsavvy_default"

# Retry on transient server errors and connection issues
_RETRY_STRATEGY = Retry(
    total=3,
    backoff_factor=0.5,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET", "POST", "DELETE"],
)


class ShopSavvyHook(BaseHook):
    """
    Hook for interacting with the ShopSavvy Data API.

    Wraps ``requests`` and handles authentication, retries, and error
    mapping so operators can focus on business logic.

    :param conn_id: Airflow connection ID (default: ``shopsavvy_default``).
    :param timeout: HTTP request timeout in seconds (default: 30).
    """

    conn_name_attr = "shopsavvy_conn_id"
    default_conn_name = DEFAULT_CONN_ID
    conn_type = "shopsavvy"
    hook_name = "ShopSavvy"

    def __init__(self, conn_id: str = DEFAULT_CONN_ID, timeout: int = 30) -> None:
        super().__init__()
        self.conn_id = conn_id
        self.timeout = timeout
        self._session: Optional[requests.Session] = None

    # ------------------------------------------------------------------
    # Connection resolution
    # ------------------------------------------------------------------

    def _connection_or_none(self) -> Optional[Any]:
        """Return the Airflow connection, or ``None`` if it is not defined.

        Only a missing connection is tolerated (the SHOPSAVVY_API_KEY env var
        then applies); any other error, e.g. an unreachable metadata DB or a
        broken secrets backend, propagates instead of being masked.
        """
        try:
            return self.get_connection(self.conn_id)
        except AirflowNotFoundException:
            return None

    def _resolve_api_key(self) -> str:
        """Return the API key, preferring the Airflow connection."""
        conn = self._connection_or_none()
        if conn is not None and conn.password:
            return conn.password

        env_key = os.environ.get("SHOPSAVVY_API_KEY")
        if env_key:
            return env_key

        raise ValueError(
            "No ShopSavvy API key found. "
            "Configure an Airflow connection (conn_id=%r, password=<api_key>) "
            "or set the SHOPSAVVY_API_KEY environment variable." % self.conn_id
        )

    def _resolve_base_url(self) -> str:
        """Return the API base URL from the connection host, or the default."""
        conn = self._connection_or_none()
        if conn is not None and conn.host:
            host = conn.host.rstrip("/")
            # Allow bare hostname — prepend https
            if not host.startswith("http"):
                host = "https://" + host
            return host
        return DEFAULT_API_BASE_URL

    @classmethod
    def get_ui_field_behaviour(cls) -> Dict[str, Any]:
        """Tailor the Airflow connection form: only Host and the API key apply."""
        return {
            "hidden_fields": ["schema", "login", "port", "extra"],
            "relabeling": {"password": "API Key"},
            "placeholders": {
                "host": DEFAULT_API_BASE_URL + " (leave blank for the default)",
                "password": "ss_live_...",
            },
        }

    # ------------------------------------------------------------------
    # Session management
    # ------------------------------------------------------------------

    def get_conn(self) -> requests.Session:
        """Return a configured ``requests.Session``, creating it if needed."""
        if self._session is None:
            api_key = self._resolve_api_key()
            session = requests.Session()
            session.headers.update(
                {
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                    "User-Agent": "airflow-provider-shopsavvy/1.0.0",
                }
            )
            adapter = HTTPAdapter(max_retries=_RETRY_STRATEGY)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            self._session = session
        return self._session

    def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """
        Make an authenticated request to the ShopSavvy API.

        :raises requests.HTTPError: on 4xx / 5xx responses.
        :returns: Parsed JSON response body.
        """
        base_url = self._resolve_base_url()
        url = f"{base_url}/{endpoint.lstrip('/')}"
        session = self.get_conn()

        response = session.request(
            method=method,
            url=url,
            params=params,
            json=json,
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.json()

    # ------------------------------------------------------------------
    # API methods
    # ------------------------------------------------------------------

    def search_products(
        self,
        query: str,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Search for products by keyword.

        :param query: Search term (e.g. ``"samsung 4k tv"``).
        :param limit: Maximum results to return (default: 20, max: 100).
        :param offset: Pagination offset.
        :returns: Raw API response dict.
        """
        params: Dict[str, Any] = {"q": query}
        if limit is not None:
            params["limit"] = limit
        if offset is not None:
            params["offset"] = offset
        return self._request("GET", "/products/search", params=params)

    def get_current_offers(
        self,
        identifier: str,
        retailer: Optional[str] = None,
        format: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Get current offers for a product.

        :param identifier: Barcode, ASIN, URL, model number, or product name.
        :param retailer: Optionally filter to a single retailer domain.
        :param format: ``"json"`` (default) or ``"csv"``.
        :returns: Raw API response dict.
        """
        params: Dict[str, Any] = {"ids": identifier}
        if retailer:
            params["retailer"] = retailer
        if format:
            params["format"] = format
        return self._request("GET", "/products/offers", params=params)

    def get_price_history(
        self,
        identifier: str,
        start_date: str,
        end_date: str,
        retailer: Optional[str] = None,
        format: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Get price history for a product over a date range.

        :param identifier: Barcode, ASIN, URL, model number, or product name.
        :param start_date: Start of range in ``YYYY-MM-DD`` format.
        :param end_date: End of range in ``YYYY-MM-DD`` format.
        :param retailer: Optionally filter to a single retailer domain.
        :param format: ``"json"`` (default) or ``"csv"``.
        :returns: Raw API response dict.
        """
        # The endpoint reads ``start``/``end`` (inclusive, ``end`` no later than
        # today, span at most 366 days). ``start_date``/``end_date`` are only
        # accepted through a server-side compatibility alias.
        params: Dict[str, Any] = {
            "ids": identifier,
            "start": start_date,
            "end": end_date,
        }
        if retailer:
            params["retailer"] = retailer
        if format:
            params["format"] = format
        return self._request("GET", "/products/offers/history", params=params)

    # ------------------------------------------------------------------
    # Context-manager support (optional but convenient)
    # ------------------------------------------------------------------

    def __enter__(self) -> "ShopSavvyHook":
        return self

    def __exit__(self, *_: Any) -> None:
        if self._session is not None:
            self._session.close()
            self._session = None

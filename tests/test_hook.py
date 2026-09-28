"""
Unit tests for ShopSavvyHook.

These tests mock the HTTP layer (``requests.Session``) and Airflow's
connection system so they run without a live ShopSavvy API key or a
running Airflow metastore.
"""

import os
import unittest
from unittest.mock import MagicMock, patch

from airflow.exceptions import AirflowNotFoundException

from shopsavvy_provider.hooks.shopsavvy import DEFAULT_API_BASE_URL, ShopSavvyHook


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_mock_connection(password="ss_test_key", host=""):
    conn = MagicMock()
    conn.password = password
    conn.host = host
    return conn


def _make_mock_response(json_data, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data
    resp.raise_for_status = MagicMock()
    return resp


# ---------------------------------------------------------------------------
# Hook construction & credential resolution
# ---------------------------------------------------------------------------

class TestShopSavvyHookInit(unittest.TestCase):
    def test_default_conn_id(self):
        hook = ShopSavvyHook()
        self.assertEqual(hook.conn_id, "shopsavvy_default")

    def test_custom_conn_id(self):
        hook = ShopSavvyHook(conn_id="my_shopsavvy")
        self.assertEqual(hook.conn_id, "my_shopsavvy")

    def test_default_timeout(self):
        hook = ShopSavvyHook()
        self.assertEqual(hook.timeout, 30)

    def test_custom_timeout(self):
        hook = ShopSavvyHook(timeout=60)
        self.assertEqual(hook.timeout, 60)


class TestShopSavvyHookApiKeyResolution(unittest.TestCase):
    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection("ss_from_conn"))
    def test_uses_connection_password(self, _mock_conn):
        hook = ShopSavvyHook()
        self.assertEqual(hook._resolve_api_key(), "ss_from_conn")

    @patch.object(ShopSavvyHook, "get_connection", side_effect=AirflowNotFoundException("no conn"))
    def test_falls_back_to_env_var(self, _mock_conn):
        with patch.dict(os.environ, {"SHOPSAVVY_API_KEY": "ss_env_key"}):
            hook = ShopSavvyHook()
            self.assertEqual(hook._resolve_api_key(), "ss_env_key")

    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection(password=""))
    def test_falls_back_to_env_when_password_empty(self, _mock_conn):
        with patch.dict(os.environ, {"SHOPSAVVY_API_KEY": "ss_env_key"}):
            hook = ShopSavvyHook()
            self.assertEqual(hook._resolve_api_key(), "ss_env_key")

    @patch.object(ShopSavvyHook, "get_connection", side_effect=AirflowNotFoundException("no conn"))
    def test_raises_when_no_key_available(self, _mock_conn):
        env = {k: v for k, v in os.environ.items() if k != "SHOPSAVVY_API_KEY"}
        with patch.dict(os.environ, env, clear=True):
            hook = ShopSavvyHook()
            with self.assertRaises(ValueError):
                hook._resolve_api_key()


class TestShopSavvyHookConnectionErrors(unittest.TestCase):
    @patch.object(ShopSavvyHook, "get_connection", side_effect=RuntimeError("metadata DB unreachable"))
    def test_non_missing_connection_errors_propagate(self, _mock_conn):
        # Only "connection not defined" falls through to the env var; other
        # failures must surface rather than silently using a different key/host.
        with patch.dict(os.environ, {"SHOPSAVVY_API_KEY": "ss_env_key"}):
            hook = ShopSavvyHook()
            with self.assertRaises(RuntimeError):
                hook._resolve_api_key()
            with self.assertRaises(RuntimeError):
                hook._resolve_base_url()


class TestShopSavvyHookUiFieldBehaviour(unittest.TestCase):
    def test_password_relabelled_as_api_key(self):
        behaviour = ShopSavvyHook.get_ui_field_behaviour()
        self.assertEqual(behaviour["relabeling"]["password"], "API Key")
        self.assertIn("login", behaviour["hidden_fields"])
        self.assertNotIn("host", behaviour["hidden_fields"])


class TestShopSavvyHookBaseUrlResolution(unittest.TestCase):
    def test_default_base_url_is_the_data_api_host(self):
        # data.shopsavvy.com has no DNS record; the Data API lives on api.shopsavvy.com.
        self.assertEqual(DEFAULT_API_BASE_URL, "https://api.shopsavvy.com/v1")

    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection(host=""))
    def test_default_base_url_when_host_empty(self, _mock_conn):
        hook = ShopSavvyHook()
        self.assertEqual(hook._resolve_base_url(), DEFAULT_API_BASE_URL)

    @patch.object(
        ShopSavvyHook,
        "get_connection",
        return_value=_make_mock_connection(host="https://custom.api.example.com/v2"),
    )
    def test_uses_connection_host(self, _mock_conn):
        hook = ShopSavvyHook()
        self.assertEqual(hook._resolve_base_url(), "https://custom.api.example.com/v2")

    @patch.object(
        ShopSavvyHook,
        "get_connection",
        return_value=_make_mock_connection(host="custom.api.example.com/v2"),
    )
    def test_prepends_https_when_missing(self, _mock_conn):
        hook = ShopSavvyHook()
        self.assertEqual(hook._resolve_base_url(), "https://custom.api.example.com/v2")

    @patch.object(ShopSavvyHook, "get_connection", side_effect=AirflowNotFoundException("no conn"))
    def test_default_url_when_connection_fails(self, _mock_conn):
        hook = ShopSavvyHook()
        self.assertEqual(hook._resolve_base_url(), DEFAULT_API_BASE_URL)


# ---------------------------------------------------------------------------
# get_conn — session creation
# ---------------------------------------------------------------------------

class TestShopSavvyHookGetConn(unittest.TestCase):
    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection())
    def test_get_conn_returns_session(self, _mock_conn):
        import requests

        hook = ShopSavvyHook()
        session = hook.get_conn()
        self.assertIsInstance(session, requests.Session)

    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection())
    def test_get_conn_is_cached(self, _mock_conn):
        hook = ShopSavvyHook()
        s1 = hook.get_conn()
        s2 = hook.get_conn()
        self.assertIs(s1, s2)

    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection("ss_abc"))
    def test_authorization_header_set(self, _mock_conn):
        hook = ShopSavvyHook()
        session = hook.get_conn()
        self.assertEqual(session.headers["Authorization"], "Bearer ss_abc")

    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection())
    def test_user_agent_header_set(self, _mock_conn):
        hook = ShopSavvyHook()
        session = hook.get_conn()
        self.assertIn("airflow-provider-shopsavvy", session.headers.get("User-Agent", ""))


# ---------------------------------------------------------------------------
# search_products
# ---------------------------------------------------------------------------

class TestShopSavvyHookSearchProducts(unittest.TestCase):
    def _make_hook(self):
        hook = ShopSavvyHook()
        hook._resolve_api_key = MagicMock(return_value="ss_test_key")
        hook._resolve_base_url = MagicMock(return_value=DEFAULT_API_BASE_URL)
        return hook

    def test_search_calls_correct_endpoint(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": [{"title": "Sony WH-1000XM5"}]})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.search_products(query="sony headphones", limit=5)
            call_kwargs = mock_req.call_args
            self.assertIn("/products/search", call_kwargs[1]["url"])
            params = call_kwargs[1]["params"]
            self.assertEqual(params["q"], "sony headphones")
            self.assertEqual(params["limit"], 5)

    def test_search_returns_parsed_json(self):
        hook = self._make_hook()
        payload = {"data": [{"title": "Test Product"}], "total": 1}
        mock_response = _make_mock_response(payload)

        with patch("requests.Session.request", return_value=mock_response):
            result = hook.search_products(query="test")
            self.assertEqual(result, payload)

    def test_search_without_optional_params(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.search_products(query="headphones")
            params = mock_req.call_args[1]["params"]
            self.assertNotIn("limit", params)
            self.assertNotIn("offset", params)


# ---------------------------------------------------------------------------
# get_current_offers
# ---------------------------------------------------------------------------

class TestShopSavvyHookGetCurrentOffers(unittest.TestCase):
    def _make_hook(self):
        hook = ShopSavvyHook()
        hook._resolve_api_key = MagicMock(return_value="ss_test_key")
        hook._resolve_base_url = MagicMock(return_value=DEFAULT_API_BASE_URL)
        return hook

    def test_offers_calls_correct_endpoint(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_current_offers(identifier="B0CHBNXN1G")
            url = mock_req.call_args[1]["url"]
            self.assertIn("/products/offers", url)

    def test_offers_passes_identifier_as_ids(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_current_offers(identifier="B0CHBNXN1G")
            params = mock_req.call_args[1]["params"]
            self.assertEqual(params["ids"], "B0CHBNXN1G")

    def test_offers_includes_retailer_when_given(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_current_offers(identifier="B0CHBNXN1G", retailer="amazon.com")
            params = mock_req.call_args[1]["params"]
            self.assertEqual(params["retailer"], "amazon.com")

    def test_offers_omits_retailer_when_not_given(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_current_offers(identifier="B0CHBNXN1G")
            params = mock_req.call_args[1]["params"]
            self.assertNotIn("retailer", params)


# ---------------------------------------------------------------------------
# get_price_history
# ---------------------------------------------------------------------------

class TestShopSavvyHookGetPriceHistory(unittest.TestCase):
    def _make_hook(self):
        hook = ShopSavvyHook()
        hook._resolve_api_key = MagicMock(return_value="ss_test_key")
        hook._resolve_base_url = MagicMock(return_value=DEFAULT_API_BASE_URL)
        return hook

    def test_history_calls_correct_endpoint(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_price_history("B0CHBNXN1G", "2024-01-01", "2024-01-31")
            url = mock_req.call_args[1]["url"]
            self.assertIn("/products/offers/history", url)

    def test_history_passes_date_params(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_price_history("B0CHBNXN1G", "2024-01-01", "2024-01-31")
            params = mock_req.call_args[1]["params"]
            # The endpoint reads start/end; start_date/end_date is only a server alias.
            self.assertEqual(params["start"], "2024-01-01")
            self.assertEqual(params["end"], "2024-01-31")
            self.assertNotIn("start_date", params)
            self.assertNotIn("end_date", params)
            self.assertEqual(params["ids"], "B0CHBNXN1G")

    def test_history_includes_retailer_when_given(self):
        hook = self._make_hook()
        mock_response = _make_mock_response({"data": []})

        with patch("requests.Session.request", return_value=mock_response) as mock_req:
            hook.get_price_history(
                "B0CHBNXN1G", "2024-01-01", "2024-01-31", retailer="amazon.com"
            )
            params = mock_req.call_args[1]["params"]
            self.assertEqual(params["retailer"], "amazon.com")


# ---------------------------------------------------------------------------
# context-manager
# ---------------------------------------------------------------------------

class TestShopSavvyHookContextManager(unittest.TestCase):
    @patch.object(ShopSavvyHook, "get_connection", return_value=_make_mock_connection())
    def test_context_manager_closes_session(self, _mock_conn):
        with ShopSavvyHook() as hook:
            hook.get_conn()
            session = hook._session
            self.assertIsNotNone(session)
        self.assertIsNone(hook._session)


# ---------------------------------------------------------------------------
# Provider info
# ---------------------------------------------------------------------------

class TestProviderInfo(unittest.TestCase):
    def test_get_provider_info_returns_required_keys(self):
        from shopsavvy_provider import get_provider_info

        info = get_provider_info()
        self.assertIn("package-name", info)
        self.assertIn("name", info)
        self.assertIn("versions", info)
        self.assertIn("connection-types", info)

    def test_provider_info_connection_type(self):
        from shopsavvy_provider import get_provider_info

        info = get_provider_info()
        conn_types = [ct["connection-type"] for ct in info["connection-types"]]
        self.assertIn("shopsavvy", conn_types)

    def test_provider_info_operators_listed(self):
        from shopsavvy_provider import get_provider_info

        info = get_provider_info()
        self.assertGreater(len(info.get("operators", [])), 0)

    def test_provider_info_sensors_listed(self):
        from shopsavvy_provider import get_provider_info

        info = get_provider_info()
        self.assertGreater(len(info.get("sensors", [])), 0)


if __name__ == "__main__":
    unittest.main()

import unittest
from unittest.mock import patch

import requests

from tap_pardot.client import (
    Client,
    Pardot5xxError,
    Pardot401Error,
    Pardot89Error,
    AuthCredsMissingError,
    InvalidInstanceUrlError,
    PardotOAuthError,
    PardotException,
    is_not_retryable_pardot_exception,
)


class MockResponse:
    """Mock HTTP response for testing."""

    def __init__(self, status_code, json_data=None, raise_for_status_error=False, text=""):
        self.status_code = status_code
        self.json_data = json_data or {}
        self.raise_for_status_error = raise_for_status_error
        self.text = text

    def json(self):
        return self.json_data

    def raise_for_status(self):
        if self.raise_for_status_error:
            raise requests.HTTPError(f"HTTP Error {self.status_code}")


class TestClientInitialization(unittest.TestCase):
    """Test Client initialization with various credential types."""

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_init_with_oauth_credentials(self, mock_refresh):
        """Test client initializes with OAuth credentials."""
        creds = {
            "refresh_token": "test_refresh_token",
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "pardot_business_unit_id": "test_bu_id",
        }
        client = Client(creds)

        self.assertEqual(client.api_version, "4")
        mock_refresh.assert_called_once()

    @patch("tap_pardot.client.Client.login")
    def test_init_with_api_key_credentials(self, mock_login):
        """Test client initializes with API key credentials."""
        creds = {
            "email": "test@example.com",
            "password": "test_password",
            "user_key": "test_user_key",
        }
        client = Client(creds)

        self.assertEqual(client.api_version, "4")
        mock_login.assert_called_once()

    def test_init_missing_credentials_raises_error(self):
        """Test client raises error when credentials are missing."""
        creds = {"start_date": "2020-01-01T00:00:00Z"}

        with self.assertRaises(AuthCredsMissingError):
            Client(creds)

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_has_oauth_values_true(self, mock_refresh):
        """Test has_oauth_values returns True with complete OAuth config."""
        creds = {
            "refresh_token": "rt",
            "client_id": "cid",
            "client_secret": "cs",
            "pardot_business_unit_id": "buid",
        }
        client = Client(creds)
        self.assertTrue(client.has_oauth_values())

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_has_oauth_values_false_missing_field(self, mock_refresh):
        """Test has_oauth_values returns False with incomplete OAuth config."""
        creds = {
            "refresh_token": "rt",
            "client_id": "cid",
            "client_secret": "cs",
            "pardot_business_unit_id": "buid",
        }
        # Need to construct without triggering init logic
        client = Client(creds)
        client.creds = {"refresh_token": "rt", "client_id": "cid"}
        self.assertFalse(client.has_oauth_values())

    @patch("tap_pardot.client.Client.login")
    def test_has_api_key_auth_values_true(self, mock_login):
        """Test has_api_key_auth_values returns True with API key config."""
        creds = {
            "email": "test@example.com",
            "password": "pwd",
            "user_key": "uk",
        }
        client = Client(creds)
        self.assertTrue(client.has_api_key_auth_values())

    @patch("tap_pardot.client.Client.login")
    def test_has_api_key_auth_values_false(self, mock_login):
        """Test has_api_key_auth_values returns False with missing fields."""
        creds = {
            "email": "test@example.com",
            "password": "pwd",
            "user_key": "uk",
        }
        client = Client(creds)
        client.creds = {"email": "test@example.com"}
        self.assertFalse(client.has_api_key_auth_values())


class TestClientLogin(unittest.TestCase):
    """Test Client login method."""

    @patch("tap_pardot.client.requests.post")
    def test_login_success(self, mock_post):
        """Test successful login returns api_key."""
        mock_post.return_value = MockResponse(
            200, json_data={"api_key": "test_api_key"}
        )

        creds = {
            "email": "test@example.com",
            "password": "test_password",
            "user_key": "test_user_key",
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = creds
            client.api_version = "4"
            client.api_key = None
            client.login()

        self.assertEqual(client.api_key, "test_api_key")

    @patch("tap_pardot.client.requests.post")
    def test_login_pardot_error(self, mock_post):
        """Test login raises PardotException on error response."""
        mock_post.return_value = MockResponse(
            200,
            json_data={
                "err": "Invalid credentials",
                "@attributes": {"err_code": 15},
            },
        )

        creds = {
            "email": "test@example.com",
            "password": "wrong_password",
            "user_key": "test_user_key",
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = creds
            client.api_version = "4"
            client.api_key = None

            with self.assertRaises(PardotException):
                client.login()

    @patch("tap_pardot.client.requests.post")
    def test_login_http_error(self, mock_post):
        """Test login raises HTTPError on non-200 response."""
        mock_post.return_value = MockResponse(
            500, raise_for_status_error=True
        )

        creds = {
            "email": "test@example.com",
            "password": "test_password",
            "user_key": "test_user_key",
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = creds
            client.api_version = "4"
            client.api_key = None

            with self.assertRaises(requests.HTTPError):
                client.login()


class TestClientRefreshCredentials(unittest.TestCase):
    """Test Client refresh_credentials method."""

    @patch("tap_pardot.client.requests.post")
    def test_refresh_credentials_success(self, mock_request):
        """Test successful credential refresh stores access_token."""
        mock_request.return_value = MockResponse(
            200, json_data={"access_token": "new_access_token"}
        )

        creds = {
            "refresh_token": "test_refresh_token",
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "pardot_business_unit_id": "test_bu_id",
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = creds
            client.api_version = "4"
            client.refresh_credentials()

        self.assertEqual(client.creds["access_token"], "new_access_token")

    @patch("tap_pardot.client.requests.post")
    def test_refresh_credentials_http_error(self, mock_request):
        """Test refresh_credentials raises on HTTP error."""
        mock_request.return_value = MockResponse(
            401, raise_for_status_error=True
        )

        creds = {
            "refresh_token": "test_refresh_token",
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "pardot_business_unit_id": "test_bu_id",
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = creds
            client.api_version = "4"

            with self.assertRaises(Exception) as ctx:
                client.refresh_credentials()
            self.assertIn("OAuth token refresh failed with status 401", str(ctx.exception))


class TestClientCredentialsFlow(unittest.TestCase):
    """Test the OAuth client credentials flow."""

    CREDS = {
        "client_id": "test_client_id",
        "client_secret": "test_client_secret",
        "pardot_business_unit_id": "test_bu_id",
        "instance_url": "https://acme.my.salesforce.com",
    }

    def _client(self, creds):
        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = dict(creds)
            client.api_version = "4"
            client.api_key = None
            return client

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_init_with_client_credentials(self, mock_refresh):
        """Client initializes via OAuth when only client credentials are configured."""
        client = Client(dict(self.CREDS))

        mock_refresh.assert_called_once()
        self.assertTrue(client.has_oauth_values())
        self.assertTrue(client.has_client_credentials_oauth_values())
        self.assertFalse(client.has_refresh_token_oauth_values())

    def test_client_credentials_requires_instance_url(self):
        """Without instance_url (or refresh_token) the OAuth config is incomplete."""
        creds = {k: v for k, v in self.CREDS.items() if k != "instance_url"}
        with self.assertRaises(AuthCredsMissingError):
            Client(creds)

    def test_client_credentials_takes_precedence(self):
        """When instance_url is present the client credentials flow is used, even with a refresh_token."""
        client = self._client({**self.CREDS, "refresh_token": "rt"})

        self.assertTrue(client.has_client_credentials_oauth_values())
        self.assertTrue(client.has_refresh_token_oauth_values())

    @patch("tap_pardot.client.requests.post")
    def test_client_credentials_used_when_refresh_token_also_set(self, mock_post):
        """With both configured, the token comes from the My Domain client credentials endpoint."""
        mock_post.return_value = MockResponse(200, json_data={"access_token": "cc_access_token"})
        client = self._client({**self.CREDS, "refresh_token": "rt"})

        client.refresh_credentials()

        mock_post.assert_called_once()
        self.assertEqual(mock_post.call_args[0][0], "https://acme.my.salesforce.com/services/oauth2/token")
        self.assertEqual(mock_post.call_args[1]["data"]["grant_type"], "client_credentials")
        self.assertFalse(client.client_credentials_disabled)

    @patch("tap_pardot.client.requests.post")
    def test_falls_back_to_refresh_token(self, mock_post):
        """A failed client credentials login falls back to the refresh token flow and stays there."""
        mock_post.side_effect = [
            MockResponse(400),
            MockResponse(200, json_data={"access_token": "rt_access_token"}),
            MockResponse(200, json_data={"access_token": "rt_access_token_2"}),
        ]
        client = self._client({**self.CREDS, "refresh_token": "rt"})

        client.refresh_credentials()

        self.assertEqual(client.creds["access_token"], "rt_access_token")
        self.assertTrue(client.client_credentials_disabled)
        self.assertFalse(client.has_client_credentials_oauth_values())
        urls = [c[0][0] for c in mock_post.call_args_list]
        self.assertEqual(urls, [
            "https://acme.my.salesforce.com/services/oauth2/token",
            "https://login.salesforce.com/services/oauth2/token",
        ])

        # Later re-auths (e.g. after a 401) go straight to the refresh token flow
        client.refresh_credentials()
        self.assertEqual(mock_post.call_args[0][0], "https://login.salesforce.com/services/oauth2/token")
        self.assertEqual(client.creds["access_token"], "rt_access_token_2")

    @patch("tap_pardot.client.requests.post")
    def test_fallback_failure_raises(self, mock_post):
        """If both flows fail the error says so."""
        mock_post.side_effect = [MockResponse(400), MockResponse(401)]
        client = self._client({**self.CREDS, "refresh_token": "rt"})

        with self.assertRaises(PardotOAuthError) as ctx:
            client.refresh_credentials()
        self.assertIn("refresh_token fallback also failed", str(ctx.exception))
        self.assertIn("OAuth token refresh failed with status 401", str(ctx.exception))

    @patch("tap_pardot.client.requests.post")
    def test_no_fallback_without_refresh_token(self, mock_post):
        """Without a refresh_token a client credentials failure is raised directly."""
        mock_post.return_value = MockResponse(400)
        client = self._client(self.CREDS)

        with self.assertRaises(PardotOAuthError) as ctx:
            client.refresh_credentials()
        self.assertIn("client credentials token request failed with status 400", str(ctx.exception))
        mock_post.assert_called_once()

    @patch("tap_pardot.client.requests.post")
    def test_no_fallback_on_connection_error(self, mock_post):
        """Only HTTP error responses trigger the fallback, not connection errors."""
        mock_post.side_effect = requests.ConnectionError("boom")
        client = self._client({**self.CREDS, "refresh_token": "rt"})

        with self.assertRaises(requests.ConnectionError):
            client.refresh_credentials()
        mock_post.assert_called_once()
        self.assertFalse(client.client_credentials_disabled)

    @patch("tap_pardot.client.requests.post")
    def test_client_credentials_token_request(self, mock_post):
        """Token is requested from the My Domain endpoint with grant_type=client_credentials."""
        mock_post.return_value = MockResponse(200, json_data={"access_token": "cc_access_token"})
        client = self._client(self.CREDS)

        client.refresh_credentials()

        self.assertEqual(client.creds["access_token"], "cc_access_token")
        args, kwargs = mock_post.call_args
        self.assertEqual(args[0], "https://acme.my.salesforce.com/services/oauth2/token")
        self.assertEqual(kwargs["data"], {
            "grant_type": "client_credentials",
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
        })
        self.assertNotIn("Authorization", kwargs["headers"])

    @patch("tap_pardot.client.requests.post")
    def test_refresh_token_request_unchanged(self, mock_post):
        """The refresh token flow still uses login.salesforce.com with basic auth."""
        mock_post.return_value = MockResponse(200, json_data={"access_token": "rt_access_token"})
        creds = {k: v for k, v in self.CREDS.items() if k != "instance_url"}
        client = self._client({**creds, "refresh_token": "rt"})

        client.refresh_credentials()

        args, kwargs = mock_post.call_args
        self.assertEqual(args[0], "https://login.salesforce.com/services/oauth2/token")
        self.assertEqual(kwargs["data"], {"grant_type": "refresh_token", "refresh_token": "rt"})
        self.assertTrue(kwargs["headers"]["Authorization"].startswith("Basic "))

    @patch("tap_pardot.client.requests.post")
    def test_client_credentials_error(self, mock_post):
        """A failed client credentials token request raises a descriptive error."""
        mock_post.return_value = MockResponse(400)
        client = self._client(self.CREDS)

        with self.assertRaises(Exception) as ctx:
            client.refresh_credentials()
        self.assertIn("client credentials token request failed with status 400", str(ctx.exception))

    def test_normalize_instance_url(self):
        """instance_url gets an https:// prefix and loses trailing slashes."""
        expected = "https://acme.my.salesforce.com"
        for value in [
            "acme.my.salesforce.com",
            " acme.my.salesforce.com/ ",
            "https://acme.my.salesforce.com",
            "https://acme.my.salesforce.com/",
        ]:
            with self.subTest(value=value):
                self.assertEqual(Client._normalize_instance_url(value), expected)

    def test_normalize_instance_url_allows_salesforce_mil(self):
        """Government cloud domains under salesforce.mil are accepted."""
        self.assertEqual(
            Client._normalize_instance_url("https://acme.my.salesforce.mil/"),
            "https://acme.my.salesforce.mil",
        )

    def test_normalize_instance_url_rejects_http(self):
        """Plain HTTP instance URLs are rejected."""
        with self.assertRaises(InvalidInstanceUrlError):
            Client._normalize_instance_url("http://acme.my.salesforce.com")

    def test_normalize_instance_url_rejects_non_salesforce_hosts(self):
        """Hosts outside salesforce.com / salesforce.mil are rejected, including userinfo tricks."""
        for value in [
            "https://evil.example",
            "https://salesforce.com@evil.example",
            "https://acme.my.salesforce.com.evil.example",
            "https://evilsalesforce.com",
        ]:
            with self.subTest(value=value):
                with self.assertRaises(InvalidInstanceUrlError):
                    Client._normalize_instance_url(value)

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_init_normalizes_instance_url(self, mock_refresh):
        """Client stores the normalized instance_url at init."""
        client = Client({**self.CREDS, "instance_url": "acme.my.salesforce.com/"})
        self.assertEqual(client.creds["instance_url"], "https://acme.my.salesforce.com")

    @patch("tap_pardot.client.Client.refresh_credentials")
    def test_init_invalid_instance_url_raises(self, mock_refresh):
        """An invalid instance_url fails at init, before any token request."""
        with self.assertRaises(InvalidInstanceUrlError):
            Client({**self.CREDS, "instance_url": "https://evil.example"})
        mock_refresh.assert_not_called()

    def test_auth_header_uses_bearer_token(self):
        """Requests use the bearer token and business unit header."""
        client = self._client({**self.CREDS, "access_token": "cc_access_token"})

        self.assertEqual(client._get_auth_header(), {
            "Authorization": "Bearer cc_access_token",
            "Pardot-Business-Unit-Id": "test_bu_id",
        })

    @patch("tap_pardot.client.requests.request")
    def test_401_requests_new_token(self, mock_request):
        """A 401 re-requests a client credentials token."""
        mock_request.return_value = MockResponse(401, json_data={})
        client = self._client({**self.CREDS, "access_token": "expired"})

        with patch.object(client, "refresh_credentials") as mock_refresh:
            with self.assertRaises(Pardot401Error):
                client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")
            self.assertEqual(mock_refresh.call_count, 3)


class TestClientMakeRequest(unittest.TestCase):
    """Test Client _make_request method."""

    def _create_client_with_oauth(self):
        """Helper to create a client with OAuth creds without triggering init."""
        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {
                "refresh_token": "rt",
                "client_id": "cid",
                "client_secret": "cs",
                "pardot_business_unit_id": "buid",
                "access_token": "test_access_token",
            }
            client.api_version = "4"
            client.api_key = None
            return client

    def _create_client_with_api_key(self):
        """Helper to create a client with API key creds without triggering init."""
        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {
                "email": "test@example.com",
                "password": "pwd",
                "user_key": "uk",
            }
            client.api_version = "4"
            client.api_key = "test_api_key"
            return client

    @patch("tap_pardot.client.requests.request")
    def test_make_request_success(self, mock_request):
        """Test successful API request returns content."""
        mock_request.return_value = MockResponse(
            200, json_data={"result": {"total_results": 1, "prospect": [{"id": 1}]}}
        )
        client = self._create_client_with_oauth()

        result = client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")
        self.assertEqual(result["result"]["total_results"], 1)

    @patch("tap_pardot.client.requests.request")
    def test_make_request_401_triggers_refresh(self, mock_request):
        """Test 401 response triggers credential refresh for OAuth."""
        mock_request.return_value = MockResponse(401, json_data={})
        client = self._create_client_with_oauth()

        with patch.object(client, "refresh_credentials") as mock_refresh:
            with self.assertRaises(Pardot401Error):
                client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")

            # Called on each retry attempt (backoff retries 3 times)
            self.assertEqual(mock_refresh.call_count, 3)

    @patch("tap_pardot.client.requests.request")
    def test_make_request_5xx_raises_error(self, mock_request):
        """Test 5xx response raises Pardot5xxError."""
        mock_request.return_value = MockResponse(500, json_data={})
        client = self._create_client_with_oauth()

        with self.assertRaises(Pardot5xxError):
            client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")

    @patch("tap_pardot.client.requests.request")
    def test_make_request_403_raises_forbidden_with_detail(self, mock_request):
        """Test 403 response raises PardotForbiddenError with endpoint and API error detail."""
        from tap_pardot.client import PardotForbiddenError
        api_error_body = '{"err":"Access denied","@attributes":{"err_code":15}}'
        mock_request.return_value = MockResponse(403, json_data={}, text=api_error_body)
        client = self._create_client_with_oauth()

        with self.assertRaises(PardotForbiddenError) as ctx:
            client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")

        error_msg = str(ctx.exception)
        self.assertIn("HTTP-Error-Code: 403", error_msg)
        self.assertIn("prospect/version/4/do/query", error_msg)
        self.assertIn("Access denied", error_msg)

    @patch("tap_pardot.client.requests.request")
    def test_make_request_403_empty_body(self, mock_request):
        """Test 403 with empty response body still includes endpoint in error."""
        from tap_pardot.client import PardotForbiddenError
        mock_request.return_value = MockResponse(403, json_data={}, text="")
        client = self._create_client_with_oauth()

        with self.assertRaises(PardotForbiddenError) as ctx:
            client._make_request("get", "https://pi.pardot.com/api/visitor/version/{}/do/query")

        error_msg = str(ctx.exception)
        self.assertIn("HTTP-Error-Code: 403", error_msg)
        self.assertIn("visitor/version/4/do/query", error_msg)
        self.assertIn("No additional details", error_msg)

    @patch("tap_pardot.client.Client.login")
    @patch("tap_pardot.client.requests.request")
    def test_make_request_error_code_1_reauths(self, mock_request, mock_login):
        """Test error code 1 triggers re-authentication."""
        # First call returns error code 1, second call after re-auth succeeds
        error_response = MockResponse(
            200,
            json_data={
                "err": "Invalid API key or user key",
                "@attributes": {"err_code": 1},
            },
        )
        success_response = MockResponse(
            200, json_data={"result": {"total_results": 1}}
        )
        mock_request.side_effect = [error_response, success_response]
        client = self._create_client_with_api_key()

        result = client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")
        mock_login.assert_called_once()
        # Verify the second request's response is returned after re-auth
        self.assertEqual(result, {"result": {"total_results": 1}})

    @patch("tap_pardot.client.requests.request")
    def test_make_request_error_code_89_switches_version(self, mock_request):
        """Test error code 89 switches API version to 3."""
        mock_request.return_value = MockResponse(
            200,
            json_data={
                "err": "Use API version 3",
                "@attributes": {"err_code": 89},
            },
        )
        client = self._create_client_with_api_key()

        with self.assertRaises(Pardot89Error):
            client._make_request("get", "https://pi.pardot.com/api/prospect/version/{}/do/query")

        self.assertEqual(client.api_version, "3")


class TestClientDescribe(unittest.TestCase):
    """Test Client describe method."""

    @patch("tap_pardot.client.Client._make_request")
    def test_describe_success(self, mock_make_request):
        """Test describe returns content on success."""
        mock_make_request.return_value = {
            "result": {"field": [{"@attributes": {"id": "field1"}}]}
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {"email": "e", "password": "p", "user_key": "u"}
            client.api_version = "4"
            client.api_key = "key"

            result = client.describe("prospect")
            self.assertIn("result", result)
            # Verify _make_request was called with correct URL pattern and params
            call_args = mock_make_request.call_args
            self.assertEqual(call_args[0][0], "get")
            self.assertIn("prospect/version/{}/do/describe", call_args[0][1])
            self.assertEqual(call_args[0][2]["format"], "json")
            self.assertEqual(call_args[0][2]["output"], "bulk")

    @patch("tap_pardot.client.Client._make_request")
    def test_describe_error_raises_exception(self, mock_make_request):
        """Test describe raises PardotException on error."""
        mock_make_request.return_value = {
            "err": "Endpoint not found",
            "@attributes": {"err_code": 71},
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {"email": "e", "password": "p", "user_key": "u"}
            client.api_version = "4"
            client.api_key = "key"

            with self.assertRaises(PardotException):
                client.describe("invalid_endpoint")


class TestClientGetPost(unittest.TestCase):
    """Test Client get and post methods."""

    @patch("tap_pardot.client.Client._make_request")
    def test_get_success(self, mock_make_request):
        """Test get method returns content."""
        mock_make_request.return_value = {
            "result": {"total_results": 2, "prospect": [{"id": 1}, {"id": 2}]}
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {"email": "e", "password": "p", "user_key": "u"}
            client.api_version = "4"
            client.api_key = "key"

            result = client.get("prospect", sort_by="id")
            self.assertEqual(result["result"]["total_results"], 2)
            # Verify _make_request called with GET method
            call_args = mock_make_request.call_args
            self.assertEqual(call_args[0][0], "get")
            self.assertIn("prospect/version/{}/do/query", call_args[0][1])
            # Verify sort_by kwarg is passed as param
            self.assertEqual(call_args[0][2]["sort_by"], "id")

    @patch("tap_pardot.client.Client._make_request")
    def test_post_success(self, mock_make_request):
        """Test post method returns content."""
        mock_make_request.return_value = {
            "result": {"total_results": 1, "visit": [{"id": 1}]}
        }

        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {"email": "e", "password": "p", "user_key": "u"}
            client.api_version = "4"
            client.api_key = "key"

            result = client.post("visit", visitor_ids="1,2,3")
            self.assertEqual(result["result"]["total_results"], 1)
            # Verify _make_request called with POST method
            call_args = mock_make_request.call_args
            self.assertEqual(call_args[0][0], "post")
            self.assertIn("visit/version/{}/do/query", call_args[0][1])
            # Verify visitor_ids kwarg is passed as param
            self.assertEqual(call_args[0][2]["visitor_ids"], "1,2,3")


class TestClientAuthHeaders(unittest.TestCase):
    """Test Client _get_auth_header method."""

    def test_oauth_auth_header(self):
        """Test auth header with OAuth credentials."""
        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {
                "refresh_token": "rt",
                "client_id": "cid",
                "client_secret": "cs",
                "pardot_business_unit_id": "buid",
                "access_token": "my_token",
            }
            client.api_version = "4"
            client.api_key = None

            headers = client._get_auth_header()
            self.assertEqual(headers["Authorization"], "Bearer my_token")
            self.assertEqual(headers["Pardot-Business-Unit-Id"], "buid")

    def test_api_key_auth_header(self):
        """Test auth header with API key credentials."""
        with patch.object(Client, "__init__", lambda self, c: None):
            client = Client(None)
            client.creds = {
                "email": "test@example.com",
                "password": "pwd",
                "user_key": "my_user_key",
            }
            client.api_version = "4"
            client.api_key = "my_api_key"

            headers = client._get_auth_header()
            self.assertIn("my_api_key", headers["Authorization"])
            self.assertIn("my_user_key", headers["Authorization"])


class TestIsNotRetryablePardotException(unittest.TestCase):
    """Test is_not_retryable_pardot_exception function."""

    def test_pardot_401_is_retryable(self):
        """Test Pardot401Error is retryable (returns False)."""
        exc = Pardot401Error()
        self.assertFalse(is_not_retryable_pardot_exception(exc))

    def test_pardot_89_is_retryable(self):
        """Test Pardot89Error is retryable (returns False)."""
        exc = Pardot89Error()
        self.assertFalse(is_not_retryable_pardot_exception(exc))

    def test_pardot_5xx_is_retryable(self):
        """Test Pardot5xxError is retryable (returns False)."""
        exc = Pardot5xxError()
        self.assertFalse(is_not_retryable_pardot_exception(exc))

    def test_pardot_exception_code_66_is_retryable(self):
        """Test PardotException with code 66 is retryable."""
        exc = PardotException(
            "Rate limit", {"@attributes": {"err_code": 66}}
        )
        self.assertFalse(is_not_retryable_pardot_exception(exc))

    def test_pardot_exception_other_code_is_not_retryable(self):
        """Test PardotException with other codes are not retryable."""
        exc = PardotException(
            "Other error", {"@attributes": {"err_code": 99}}
        )
        self.assertTrue(is_not_retryable_pardot_exception(exc))


if __name__ == "__main__":
    unittest.main()

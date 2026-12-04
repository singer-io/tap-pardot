from base64 import b64encode
from urllib.parse import urlparse

import backoff
import requests
import singer

LOGGER = singer.get_logger()

AUTH_URL = "https://pi.pardot.com/api/login/version/3"
ENDPOINT_BASE = "https://pi.pardot.com/api/"
OAUTH_TOKEN_PATH = "/services/oauth2/token"
REFRESH_URL = "https://login.salesforce.com" + OAUTH_TOKEN_PATH


class Pardot5xxError(Exception):
    pass

class Pardot401Error(Exception):
    pass

class Pardot89Error(Exception):
    pass

class PardotForbiddenError(Exception):
    pass

class AuthCredsMissingError(Exception):
    def __init__(self, message):
        super().__init__(message)

class InvalidInstanceUrlError(Exception):
    pass

class PardotOAuthError(Exception):
    """Salesforce returned a non-200 response to an OAuth token request."""

class PardotException(Exception):
    def __init__(self, message, response_content):
        self.code = response_content.get("@attributes", {}).get("err_code")
        self.response = response_content
        super().__init__(message)


def is_not_retryable_pardot_exception(exc):
    if isinstance(exc, Pardot401Error):
        return False
    if isinstance(exc, Pardot89Error):
        return False
    if isinstance(exc, Pardot5xxError):
        return False
    if exc.code == 66:
        LOGGER.warn("Exceeded concurrent request limit, backing off exponentially.")
        return False
    return True


class Client:
    """Lightweight Client wrapper to allow switching between version 3 and 4 API based
    on availability, if desired."""

    api_version = None
    api_key = None
    creds = None
    # Set once a client credentials login fails and the refresh token flow
    # takes over, so later re-auths stay on the refresh token flow.
    client_credentials_disabled = False
    endpoint_base = ENDPOINT_BASE

    get_url = "{}/version/{}/do/query"
    describe_url = "{}/version/{}/do/describe"

    @staticmethod
    def _normalize_endpoint_base(endpoint_base):
        endpoint_base = (endpoint_base or ENDPOINT_BASE).strip()
        return endpoint_base.rstrip('/') + '/'

    def __init__(self, creds):
        self.creds = creds
        self.api_version = "4"
        self.endpoint_base = self._normalize_endpoint_base(
            creds.get('pardot_api_url', ENDPOINT_BASE)
        )
        if creds.get('instance_url'):
            creds['instance_url'] = self._normalize_instance_url(creds['instance_url'])
        if self.has_oauth_values():
            self.refresh_credentials()
        elif self.has_api_key_auth_values():
            self.login()
        else:
            raise AuthCredsMissingError(
                "Requires OAuth credentials: client_id, client_secret and pardot_business_unit_id, "
                "plus either refresh_token (refresh token flow) or instance_url "
                "(client credentials flow); or API key credentials: email, password and user_key."
            )

    def _has_base_oauth_values(self):
        return bool(
            self.creds.get('client_id')
            and self.creds.get('client_secret')
            and self.creds.get('pardot_business_unit_id')
        )

    def has_refresh_token_oauth_values(self):
        return self._has_base_oauth_values() and bool(self.creds.get('refresh_token'))

    def has_client_credentials_oauth_values(self):
        # The client credentials flow takes precedence when instance_url is configured
        return (
            self._has_base_oauth_values()
            and bool(self.creds.get('instance_url'))
            and not self.client_credentials_disabled
        )

    def has_oauth_values(self):
        return self.has_refresh_token_oauth_values() or self.has_client_credentials_oauth_values()

    def has_api_key_auth_values(self):
        return self.creds.get('email') and self.creds.get('password') and self.creds.get('user_key')

    @backoff.on_exception(
        backoff.expo,
        (PardotException,Pardot5xxError),
        giveup=is_not_retryable_pardot_exception,
        jitter=None,
    )
    def login(self):
        response = requests.post(
            AUTH_URL,
            data={
                "email": self.creds["email"],
                "password": self.creds["password"],
                "user_key": self.creds["user_key"],
            },
            params={"format": "json"},
        )

        # 5xx errors should be retried
        if response.status_code >= 500:
            raise Pardot5xxError()

        content = response.json()
        self._check_error(content, "authenticating")


        self.api_key = content["api_key"]


    def _check_error(self, content, activity):
        error_message = content.get("err")
        if error_message:
            error_code = content["@attributes"]["err_code"]
            raise PardotException(
                "Pardot returned error code {} while {}. Message: {}".format(
                    error_code, activity, error_message
                ),
                content,
            )

    def _get_auth_header(self):
        if self.has_oauth_values():
            headers = {
                "Authorization": "Bearer {}".format(self.creds["access_token"]),
                "Pardot-Business-Unit-Id": self.creds["pardot_business_unit_id"]
            }
        # This is the case where the tap has api_key auth config set up
        else:
            headers = {
                "Authorization": "Pardot api_key={}, user_key={}".format(
                    self.api_key, self.creds["user_key"]
                )
            }

        return headers

    @staticmethod
    def _normalize_instance_url(instance_url):
        """Normalize a Salesforce My Domain URL, e.g. https://<my-domain>.my.salesforce.com"""
        instance_url = instance_url.strip()
        if instance_url.startswith('http://'):
            raise InvalidInstanceUrlError(
                f"instance_url must use HTTPS: '{instance_url}'")
        if not instance_url.startswith('https://'):
            LOGGER.warning("instance_url missing 'https://' prefix, adding it: '%s'", instance_url)
            instance_url = 'https://' + instance_url
        # Parse the hostname to prevent SSRF via URL tricks (e.g. https://salesforce.com@evil.example)
        hostname = urlparse(instance_url).hostname or ''
        if hostname != 'salesforce.com' and not hostname.endswith('.salesforce.com') and \
                hostname != 'salesforce.mil' and not hostname.endswith('.salesforce.mil'):
            raise InvalidInstanceUrlError(
                f"instance_url must be a Salesforce domain "
                f"(e.g. https://<my-domain>.my.salesforce.com), got: '{instance_url}'")
        return instance_url.rstrip('/')

    def refresh_credentials(self):
        if not self.has_client_credentials_oauth_values():
            self._login_with_refresh_token()
            return

        try:
            self._login_with_client_credentials()
        except PardotOAuthError:
            if not self.has_refresh_token_oauth_values():
                raise
            LOGGER.warning("Client credentials login failed; retrying with the legacy refresh_token flow.")
            self.client_credentials_disabled = True
            try:
                self._login_with_refresh_token()
            except Exception as fallback_error:
                raise PardotOAuthError(
                    "Client credentials login failed and legacy refresh_token fallback also failed: "
                    f"{fallback_error}"
                ) from fallback_error

    def _login_with_client_credentials(self):
        # Salesforce requires the org's My Domain URL for the client
        # credentials flow; login.salesforce.com is not supported.
        LOGGER.info("Attempting login via OAuth2 client_credentials flow")
        response = requests.post(
            self.creds["instance_url"] + OAUTH_TOKEN_PATH,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "client_credentials",
                "client_id": self.creds["client_id"],
                "client_secret": self.creds["client_secret"],
            },
            timeout=30,
        )

        if response.status_code != 200:
            raise PardotOAuthError(
                f"OAuth client credentials token request failed with status {response.status_code}. "
                "Verify that instance_url, client_id, and client_secret are valid "
                "and that the client credentials flow is enabled for the connected app."
            )

        self.creds["access_token"] = response.json()["access_token"]
        LOGGER.info("OAuth2 login successful using client_credentials flow")

    def _login_with_refresh_token(self):
        LOGGER.info("Attempting login via OAuth2 refresh_token flow")
        header_token = b64encode((self.creds["client_id"] + ":" + self.creds["client_secret"]).encode('utf-8'))
        response = requests.post(
            REFRESH_URL,
            headers={
                "Authorization": "Basic " + header_token.decode('utf-8'),
                "Content-Type": "application/x-www-form-urlencoded"
            },
            data={
                "grant_type": "refresh_token",
                "refresh_token": self.creds["refresh_token"],
            },
            timeout=30,
        )

        if response.status_code != 200:
            raise PardotOAuthError(
                f"OAuth token refresh failed with status {response.status_code}. "
                "Verify that refresh_token, client_id, and client_secret are valid."
            )

        self.creds["access_token"] = response.json()["access_token"]
        LOGGER.info("OAuth2 login successful using refresh_token flow")


    @backoff.on_exception(
        backoff.expo,
        (Pardot401Error,Pardot89Error),
        max_tries=3,
        giveup=is_not_retryable_pardot_exception,
    )
    def _make_request(self, method, url, params=None):
        full_url = url.format(self.api_version)
        LOGGER.info(
            "%s - Making request to %s endpoint %s, with params %s",
            full_url,
            method.upper(),
            full_url,
            params,
        )

        response = requests.request(
            method, full_url, headers=self._get_auth_header(), params=params
        )

        if response.status_code == 401:
            if self.has_oauth_values():
                LOGGER.warning("Received a 401 unauthenticated error from Pardot. Reauthing and retrying the request.")
                self.refresh_credentials()
                raise Pardot401Error

        # 403 errors indicate the credentials lack access
        if response.status_code == 403:
            error_detail = response.text[:200] if response.text else "No additional details"
            raise PardotForbiddenError(
                f"URL: {full_url}, HTTP-Error-Code: 403, HTTP-Error-Message: {error_detail}"
            )

        # 5xx errors should be retried
        if response.status_code >= 500:
            raise Pardot5xxError()

        response.raise_for_status()

        content = response.json()
        error_message = content.get("err")

        if error_message:
            error_code = content["@attributes"]["err_code"]

            # Error code 1 indicates a bad api_key or user_key
            # If we get error code 1 then re-authenticate login
            # http://developer.pardot.com/kb/error-codes-messages/#error-code-1


            if error_code == 1:
                LOGGER.info("API key or user key expired -- Reauthenticating")
                self.login()
                response = requests.request(
                    method, full_url, headers=self._get_auth_header(), params=params
                )
                content = response.json()
            if error_code == 89:
                # 89 specifically means you are using api version 4 and should use 3
                # https://developer.pardot.com/kb/error-codes-messages/#error-code-89
                LOGGER.info("Pardot returned error code 89, switching to api version 3")
                self.api_version = "3"
                raise Pardot89Error

        return content

    @backoff.on_exception(
        backoff.expo,
        (PardotException,Pardot5xxError),
        giveup=is_not_retryable_pardot_exception,
    )
    def describe(self, endpoint, **kwargs):
        url = (self.endpoint_base + self.describe_url).format(endpoint, '{}')

        params = {"format": "json", "output": "bulk", **kwargs}

        content = self._make_request("get", url, params)

        self._check_error(content, "describing endpoint")

        return content

    @backoff.on_exception(
        backoff.expo,
        (PardotException,Pardot5xxError),
        giveup=is_not_retryable_pardot_exception,
        jitter=None,
    )
    def _fetch(self, method, endpoint, format_params, **kwargs):
        base_formatting = [endpoint, '{}']
        if format_params:
            base_formatting.extend(format_params)
        url = (self.endpoint_base + self.get_url).format(*base_formatting)

        params = {"format": "json", "output": "bulk", **kwargs}

        content = self._make_request(method, url, params)

        self._check_error(content, "retrieving endpoint")

        return content

    def get(self, endpoint, format_params=None, **kwargs):
        return self._fetch("get", endpoint, format_params, **kwargs)

    def post(self, endpoint, format_params=None, **kwargs):
        return self._fetch("post", endpoint, format_params, **kwargs)

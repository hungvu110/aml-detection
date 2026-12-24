"""Sign-in of the console's pages with Keycloak (doc 14 s12): OIDC authorization code with PKCE (S256), state and nonce.

The browser talks to Keycloak's public address (the issuer, https://keycloak.platform.localhost/realms/aml); the console
exchanges the code and reads the signing keys at Keycloak's address inside the cluster (http://keycloak.platform.svc:8080).
The ID token is checked: RS256 signature from the realm's keys, issuer, audience (the client), expiry and nonce.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Callable

import jwt


class SignInError(Exception):
    """The sign-in failed; the message is safe to show (no token, no secret)."""


@dataclass(frozen=True)
class OidcConfig:
    issuer: str          # as in the tokens, and as the browser reaches it
    internal_url: str    # Keycloak inside the cluster, for the code exchange and the keys
    realm: str
    client_id: str
    client_secret: str
    redirect_uri: str    # https://access.aml.localhost/auth/callback
    after_logout: str    # https://access.aml.localhost/ui

    @property
    def authorization_endpoint(self) -> str:
        return f"{self.issuer}/protocol/openid-connect/auth"

    @property
    def end_session_endpoint(self) -> str:
        return f"{self.issuer}/protocol/openid-connect/logout"

    @property
    def token_endpoint(self) -> str:
        return f"{self.internal_url.rstrip('/')}/realms/{self.realm}/protocol/openid-connect/token"

    @property
    def jwks_uri(self) -> str:
        return f"{self.internal_url.rstrip('/')}/realms/{self.realm}/protocol/openid-connect/certs"


def new_login() -> dict[str, str]:
    """The values kept in the session between the redirect to Keycloak and the callback."""
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return {"state": secrets.token_urlsafe(24), "nonce": secrets.token_urlsafe(24), "verifier": verifier,
            "challenge": challenge}


def _post_form(url: str, form: dict[str, str]) -> dict:
    request = urllib.request.Request(url, data=urllib.parse.urlencode(form).encode())
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.loads(response.read())
    except OSError as error:
        raise SignInError("Keycloak did not accept the sign-in code") from error


class Oidc:
    def __init__(self, config: OidcConfig, post_form: Callable[[str, dict], dict] = _post_form,
                 signing_key: Callable[[str], object] | None = None) -> None:
        self.config = config
        self._post_form = post_form
        if signing_key is None:
            jwks = jwt.PyJWKClient(config.jwks_uri, cache_keys=True)
            signing_key = lambda token: jwks.get_signing_key_from_jwt(token).key  # noqa: E731
        self._signing_key = signing_key

    def authorize_url(self, login: dict[str, str]) -> str:
        query = {"response_type": "code", "client_id": self.config.client_id, "redirect_uri": self.config.redirect_uri,
                 "scope": "openid email profile", "state": login["state"], "nonce": login["nonce"],
                 "code_challenge": login["challenge"], "code_challenge_method": "S256"}
        return f"{self.config.authorization_endpoint}?{urllib.parse.urlencode(query)}"

    def logout_url(self, id_token: str | None) -> str:
        query = {"client_id": self.config.client_id, "post_logout_redirect_uri": self.config.after_logout}
        if id_token:
            query["id_token_hint"] = id_token
        return f"{self.config.end_session_endpoint}?{urllib.parse.urlencode(query)}"

    def finish(self, code: str, login: dict[str, str]) -> tuple[dict, str]:
        """Exchange the code; return the checked claims of the ID token, and the ID token (for the logout hint)."""
        tokens = self._post_form(self.config.token_endpoint, {
            "grant_type": "authorization_code", "code": code, "redirect_uri": self.config.redirect_uri,
            "client_id": self.config.client_id, "client_secret": self.config.client_secret,
            "code_verifier": login["verifier"]})
        id_token = tokens.get("id_token")
        if not id_token:
            raise SignInError("Keycloak returned no ID token")
        try:
            claims = jwt.decode(id_token, self._signing_key(id_token), algorithms=["RS256"],
                                audience=self.config.client_id, issuer=self.config.issuer,
                                options={"require": ["exp", "iat", "iss", "aud", "sub"]})
        except jwt.PyJWTError as error:
            raise SignInError(f"the ID token is not valid: {error.__class__.__name__}") from error
        if claims.get("nonce") != login["nonce"]:
            raise SignInError("the ID token does not answer this sign-in (nonce)")
        return claims, id_token

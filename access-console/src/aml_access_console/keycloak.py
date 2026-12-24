"""Read-only client of the Keycloak admin API (doc 14 s7). Standard library only.

The console signs in as the service account of its client `access-console` (client credentials). That account holds three
roles of the client realm-management, all read-only: view-users, query-groups, view-clients. The Keycloak chart's
provisioner Job makes the client and gives it those roles (deploy/helm/keycloak/files/provision_clients.py).
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Protocol

PAGE = 500


class KeycloakError(Exception):
    """Keycloak could not be read; the caller keeps what it had."""


class Directory(Protocol):
    """What the sync needs from Keycloak; tests give a fake."""

    def group_members(self, group: str) -> list[dict] | None:
        """Members of the top-level group with this name (username, email, enabled); None if there is no such group."""

    def service_account(self, client_id: str) -> dict | None:
        """The service-account user of the client with this clientId; None if there is no such client or account."""

    def group_names(self) -> list[str]:
        """The names of the top-level groups of the realm (to show the groups that no role reads)."""


class KeycloakDirectory:
    def __init__(self, base_url: str, realm: str, client_id: str, client_secret: str, timeout: float = 10) -> None:
        self._base, self._realm, self._timeout = base_url.rstrip("/"), realm, timeout
        self._client_id, self._secret = client_id, client_secret
        self._token, self._expires = "", 0.0

    def _access_token(self) -> str:
        if time.time() < self._expires - 30:
            return self._token
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": self._client_id,
                                       "client_secret": self._secret}).encode()
        url = f"{self._base}/realms/{self._realm}/protocol/openid-connect/token"
        answer = self._send(urllib.request.Request(url, data=form))
        self._token, self._expires = answer["access_token"], time.time() + float(answer.get("expires_in", 60))
        return self._token

    def _send(self, request: urllib.request.Request):
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                return json.loads(response.read() or b"null")
        except (urllib.error.URLError, TimeoutError, ValueError) as error:
            raise KeycloakError(f"{request.get_method()} {request.full_url.split('?')[0]}: {error}") from error

    def _get(self, path: str, **query: str | int):
        url = f"{self._base}/admin/realms/{self._realm}{path}"
        if query:
            url += "?" + urllib.parse.urlencode(query)
        return self._send(urllib.request.Request(url, headers={"Authorization": f"Bearer {self._access_token()}"}))

    def group_members(self, group: str) -> list[dict] | None:
        found = [g for g in self._get("/groups", search=group, exact="true", briefRepresentation="true") or []
                 if g.get("name") == group]
        if not found:
            return None
        members, first = [], 0
        while True:
            page = self._get(f"/groups/{found[0]['id']}/members", first=first, max=PAGE, briefRepresentation="false") or []
            members += page
            if len(page) < PAGE:
                return members
            first += PAGE

    def group_names(self) -> list[str]:
        return sorted(g["name"] for g in self._get("/groups", briefRepresentation="true", max=PAGE) or [])

    def service_account(self, client_id: str) -> dict | None:
        clients = self._get("/clients", clientId=client_id) or []
        if not clients or not clients[0].get("serviceAccountsEnabled"):
            return None
        return self._get(f"/clients/{clients[0]['id']}/service-account-user")

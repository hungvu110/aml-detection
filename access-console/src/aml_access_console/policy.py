"""The policy data that the console owns and serves to OPA (doc 14 s8).

It is the part of deploy/helm/opa/files/data.json that OPA reads from the bundle: `roles`, `grants` and
`location_grants`. `bootstrap_admin` is not here: it stays in Git, so the console can never lock everyone out (guard G4).
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

# Keys of data.json that the bundle owns: OPA's bundle roots.
ROOTS = ("roles", "grants", "location_grants")
BOOTSTRAP_ADMIN = "bootstrap_admin"

_NAME = re.compile(r"^[a-z][a-z0-9_-]*$")  # roles, catalogs and schemas: analyst, svc-pipeline, aml_ibm
_PRIVILEGE = re.compile(r"^[A-Z][A-Z_]*$")  # SELECT, CREATE_EXTERNAL_TABLE
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+$")


class PolicyError(ValueError):
    """The policy data is not valid; the message says what to fix."""


def _distinct(values: list[str], what: str) -> list[str]:
    if not values:
        raise ValueError(f"{what} must not be empty")
    if len(set(values)) != len(values):
        raise ValueError(f"{what} has duplicates: {values}")
    return values


def _privileges(values: list[str]) -> list[str]:
    for value in values:
        if not _PRIVILEGE.match(value):
            raise ValueError(f"privilege {value!r} must be upper-case letters and underscores")
    return _distinct(values, "privileges")


def _name_or_star(value: str, what: str) -> str:
    if value != "*" and not _NAME.match(value):
        raise ValueError(f"{what} {value!r} is not a valid name")
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


class Grant(_Strict):
    """Role → catalogs → one schema (`*` for every schema) → privileges."""

    role: str
    catalogs: list[str]
    schema_: str = Field(alias="schema")
    privileges: list[str]

    @field_validator("catalogs")
    @classmethod
    def _check_catalogs(cls, values: list[str]) -> list[str]:
        return _distinct([_name_or_star(v, "catalog") for v in values], "catalogs")

    @field_validator("schema_")
    @classmethod
    def _check_schema(cls, value: str) -> str:
        return _name_or_star(value, "schema")

    @field_validator("privileges")
    @classmethod
    def _check_privileges(cls, values: list[str]) -> list[str]:
        return _privileges(values)


class LocationGrant(_Strict):
    """Role → storage locations (bucket names) → privileges on external locations."""

    role: str
    locations: list[str]
    privileges: list[str]

    @field_validator("locations")
    @classmethod
    def _check_locations(cls, values: list[str]) -> list[str]:
        return _distinct(values, "locations")

    @field_validator("privileges")
    @classmethod
    def _check_privileges(cls, values: list[str]) -> list[str]:
        return _privileges(values)


class PolicyContent(_Strict):
    """One version of the policy data: exactly what goes into the bundle."""

    roles: dict[str, list[str]]
    grants: list[Grant]
    location_grants: list[LocationGrant]

    @field_validator("roles")
    @classmethod
    def _check_roles(cls, roles: dict[str, list[str]]) -> dict[str, list[str]]:
        for role, members in roles.items():
            if not _NAME.match(role):
                raise ValueError(f"role {role!r} is not a valid name")
            for member in members:
                if not _EMAIL.match(member):
                    raise ValueError(f"member {member!r} of role {role!r} is not an e-mail address")
            if len(set(members)) != len(members):
                raise ValueError(f"role {role!r} lists a member twice")
        return roles

    @model_validator(mode="after")
    def _check_known_roles(self) -> PolicyContent:
        for grant in [*self.grants, *self.location_grants]:
            if grant.role not in self.roles:
                raise ValueError(f"a grant names the role {grant.role!r}, which is not in roles")
        return self

    def to_data(self) -> dict[str, Any]:
        """The JSON object of the bundle's data.json (the same shape as deploy/helm/opa/files/data.json)."""
        return self.model_dump(mode="json", by_alias=True)

    def sha256(self) -> str:
        return hashlib.sha256(canonical_json(self.to_data())).hexdigest()


def canonical_json(value: Any) -> bytes:
    """Keys sorted, no spaces: the form OPA hashes when it checks a signed bundle, and a stable form to compare."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def parse(data: dict[str, Any]) -> PolicyContent:
    """Validate policy data. `bootstrap_admin` is refused: it lives in Git only."""
    if BOOTSTRAP_ADMIN in data:
        raise PolicyError(f"{BOOTSTRAP_ADMIN} cannot be part of the console's policy (it stays in Git)")
    try:
        return PolicyContent.model_validate(data)
    except ValidationError as error:
        raise PolicyError(str(error)) from error


def from_seed(data: dict[str, Any]) -> PolicyContent:
    """The console's part of a full data.json (the seed of version 1): drops `bootstrap_admin`, keeps the bundle roots."""
    unknown = set(data) - set(ROOTS) - {BOOTSTRAP_ADMIN}
    if unknown:
        raise PolicyError(f"unknown keys in the seed: {sorted(unknown)}")
    return parse({key: data[key] for key in ROOTS if key in data})

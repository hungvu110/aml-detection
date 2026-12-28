"""The policy data that the console owns and serves to OPA (doc 14 s8).

It is the part of deploy/helm/opa/files/data.json that OPA reads from the bundle: `roles`, `grants` and
`location_grants` and `denies`, and the Keycloak maps `users` (username -> e-mail) and `groups` (group -> usernames), which come
from the sync, not from the version. A grant or deny names its subjects either as a role (the older form) or as Keycloak users
by username and Keycloak groups (doc 14 s16.7). `bootstrap_admin` and `fixed_denies` are not here: they stay in Git, so the console can never
lock everyone out (guard G4) nor lift a hard rule of doc 06 (doc 14 s16.1).
`role_sources` (doc 14 s7) says where the members of each role come from in Keycloak: a group, or the service account of a
client. It is kept with the version but never sent to OPA, whose bundle owns only ROOTS.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from typing import Any

from pydantic import (BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, ValidationError, field_validator,
                      model_serializer, model_validator)

# Keys of data.json that the bundle owns: OPA's bundle roots.
# Since step C of doc 14 s16.7 the bundle has no roles: uc.rego reads users and groups only.
ROOTS = ("grants", "location_grants", "denies", "users", "groups")
MAPS = ("users", "groups")              # roots filled by the Keycloak sync, never written in a version
WRITTEN = ("roles", "grants", "location_grants", "denies")   # what a version holds (roles: older versions only)
BOOTSTRAP_ADMIN = "bootstrap_admin"
CONSOLE_LOOKUP = "console_lookup"   # the console's own UC identity: BROWSE only (uc.rego), so it is not the console's to give
FIXED_DENIES = "fixed_denies"
GIT_ONLY = (BOOTSTRAP_ADMIN, CONSOLE_LOOKUP, FIXED_DENIES)

_NAME = re.compile(r"^[a-z][a-z0-9_-]*$")  # roles, catalogs and schemas: analyst, svc-pipeline, aml_ibm
_PRIVILEGE = re.compile(r"^[A-Z][A-Z_]*$")  # SELECT, CREATE_EXTERNAL_TABLE
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+$")
# Keycloak keeps usernames in lower case (service accounts: service-account-<client>); group names are freer, but not paths.
_USERNAME = re.compile(r"[a-z0-9][a-z0-9._@+-]{0,254}")
_GROUP = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9 ._-]{0,98}[A-Za-z0-9._-])?")   # no space at either end
SUBJECT_FIELDS = ("users", "groups", "except_users", "except_groups")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
# What OPA's time.parse_rfc3339_ns accepts: Python's fromisoformat also takes "2027-01-31 00:00+0700", which OPA does not
# parse, and a date OPA cannot parse would make a grant that never ends.
_RFC3339 = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$")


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
    if value != "*" and not _NAME.fullmatch(value):
        raise ValueError(f"{what} {value!r} is not a valid name")
    return value


def _rfc3339(value: str | None) -> str | None:
    """An instant with its time zone (the Rego reads it with time.parse_rfc3339_ns), e.g. 2027-01-22T00:00:00Z."""
    if value is None:
        return None
    if not _RFC3339.match(value):
        raise ValueError(f"{value!r} is not an RFC 3339 time such as 2027-01-22T00:00:00Z or 2027-01-22T00:00:00+07:00")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"{value!r} is not an RFC 3339 time such as 2027-01-22T00:00:00Z") from error
    if parsed.tzinfo is None:
        raise ValueError(f"{value!r} has no time zone: write Z or +07:00")
    return value


def _usernames(values: list[str], star: bool = False) -> list[str]:
    for value in values:
        if not (star and value == "*") and not _USERNAME.fullmatch(value):
            raise ValueError(f"{value!r} is not a Keycloak username (lower case, as Keycloak keeps it)")
    if len(set(values)) != len(values):
        raise ValueError(f"users has duplicates: {values}")
    return values


def _groups(values: list[str], star: bool = False) -> list[str]:
    for value in values:
        if not (star and value == "*") and not _GROUP.fullmatch(value):
            raise ValueError(f"{value!r} is not a Keycloak group name")
    if len(set(values)) != len(values):
        raise ValueError(f"groups has duplicates: {values}")
    return values


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


class _Subjects(BaseModel):
    """Keycloak users and groups of a grant or a deny. Empty lists are not stored, so a version written with roles only keeps
    the bytes, and the hash, it always had."""

    users: list[str] = Field(default_factory=list)
    groups: list[str] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def _drop_empty_subjects(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if not (k in SUBJECT_FIELDS and v == []) and not (k == "role" and v is None)}


class _Dated(_Strict):
    """valid_from and valid_until (doc 14 s16.2): a grant stops at its end date without a new version."""

    valid_from: str | None = None
    valid_until: str | None = None

    @field_validator("valid_from", "valid_until")
    @classmethod
    def _check_time(cls, value: str | None) -> str | None:
        return _rfc3339(value)

    @model_validator(mode="after")
    def _check_order(self):
        if self.valid_from and self.valid_until and \
                datetime.fromisoformat(self.valid_from.replace("Z", "+00:00")) >= \
                datetime.fromisoformat(self.valid_until.replace("Z", "+00:00")):
            raise ValueError("valid_from must be before valid_until")
        return self


def _every_or_names(values: list[str], what: str) -> list[str] | None:
    """["*"] is every one, stored as None (so it is the same policy as without the field); "*" next to names is refused."""
    _distinct(values, what)
    if "*" in values and len(values) > 1:
        raise ValueError(f"{what} are either \"*\" or names, not both: {values}")
    return None if values == ["*"] else values


class _Resource(BaseModel):
    """Below the schema, as Ranger's resources (doc 14 s16.8): some tables, and in them some columns. None means every one.
    Unity Catalog asks about tables only: uc.rego gives nothing for a grant limited to columns (the Spark extension of phase
    6 reads them) and refuses the whole table for a deny limited to columns."""

    tables: list[str] | None = None
    columns: list[str] | None = None

    @field_validator("tables")
    @classmethod
    def _check_tables(cls, values: list[str] | None) -> list[str] | None:
        if values is None:
            return None
        return _every_or_names([_name_or_star(v, "table") for v in values], "tables")

    @field_validator("columns")
    @classmethod
    def _check_columns(cls, values: list[str] | None) -> list[str] | None:
        if values is None:
            return None
        for value in values:
            if value != "*" and not _COLUMN.fullmatch(value):
                raise ValueError(f"column {value!r} is not a valid name")
        return _every_or_names(values, "columns")

    @model_validator(mode="after")
    def _check_columns_need_tables(self):
        if self.columns is not None and self.tables is None:
            raise ValueError("columns need tables: name the tables whose columns they are")
        return self


def where(entry: dict) -> str:
    """The resource of an entry, as the pages write it: aml_ibm · gold · alert · columns score."""
    places = entry.get("catalogs") or entry.get("locations") or []
    words = [", ".join(places)]
    if entry.get("schema"):
        words.append(entry["schema"])
    if entry.get("tables"):
        words.append(", ".join(entry["tables"]))
    if entry.get("columns"):
        words.append("columns " + ", ".join(entry["columns"]))
    return " · ".join(words)


def _one_form(entry: _Subjects, role: str | None) -> None:
    if role is not None and (entry.users or entry.groups):
        raise ValueError("a grant names either a role or users and groups, not both")
    if role is None and not (entry.users or entry.groups):
        raise ValueError("a grant names no one: give users, groups or a role")


class Grant(_Dated, _Subjects, _Resource):
    """Who (a role, or Keycloak users and groups) → catalogs → one schema (`*` for every schema) → privileges."""

    role: str | None = None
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

    @field_validator("users")
    @classmethod
    def _check_users(cls, values: list[str]) -> list[str]:
        return _usernames(values)

    @field_validator("groups")
    @classmethod
    def _check_groups(cls, values: list[str]) -> list[str]:
        return _groups(values)

    @model_validator(mode="after")
    def _check_form(self) -> Grant:
        _one_form(self, self.role)
        return self


class RoleSource(_Strict):
    """Where the members of a role come from: the members of one Keycloak group, or the service account of one client."""

    group: str | None = None
    client: str | None = None

    @model_validator(mode="after")
    def _check_one(self) -> RoleSource:
        if (self.group is None) == (self.client is None):
            raise ValueError("a role source names exactly one of group or client")
        return self


def default_role_sources(roles: dict[str, list[str]]) -> dict[str, RoleSource]:
    """The convention of the realm aml (deploy/values/keycloak/README.md): role X is the group grp_X; svc-X is the client svc-X."""
    return {role: RoleSource(client=role) if role.startswith("svc-") else RoleSource(group=f"grp_{role}") for role in roles}


class LocationGrant(_Dated, _Subjects):
    """Who → storage locations (bucket names) → privileges on external locations."""

    role: str | None = None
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

    @field_validator("users")
    @classmethod
    def _check_users(cls, values: list[str]) -> list[str]:
        return _usernames(values)

    @field_validator("groups")
    @classmethod
    def _check_groups(cls, values: list[str]) -> list[str]:
        return _groups(values)

    @model_validator(mode="after")
    def _check_form(self) -> LocationGrant:
        _one_form(self, self.role)
        return self


class Deny(_Strict, _Subjects, _Resource):
    """Refuses `privileges` on catalogs/schema to `roles`, `users` or `groups` ("*" in any: everyone), unless the principal is
    in its exceptions (except_roles, except_users, except_groups; doc 14 s16.1). A deny beats every grant."""

    name: str
    why: str = ""
    roles: list[str] = Field(default_factory=list)
    except_roles: list[str] = Field(default_factory=list)
    except_users: list[str] = Field(default_factory=list)
    except_groups: list[str] = Field(default_factory=list)
    catalogs: list[str]
    schema_: str = Field(alias="schema")
    privileges: list[str]

    @field_validator("catalogs", "privileges")
    @classmethod
    def _check_lists(cls, values: list[str]) -> list[str]:
        return _distinct(values, "a deny list")

    @field_validator("roles", "except_roles")
    @classmethod
    def _check_roles(cls, values: list[str]) -> list[str]:
        if len(set(values)) != len(values):
            raise ValueError(f"a deny list has duplicates: {values}")
        return values

    @field_validator("users")
    @classmethod
    def _check_users(cls, values: list[str]) -> list[str]:
        return _usernames(values, star=True)

    @field_validator("groups")
    @classmethod
    def _check_groups(cls, values: list[str]) -> list[str]:
        return _groups(values, star=True)

    @field_validator("except_users")
    @classmethod
    def _check_except_users(cls, values: list[str]) -> list[str]:
        return _usernames(values)

    @field_validator("except_groups")
    @classmethod
    def _check_except_groups(cls, values: list[str]) -> list[str]:
        return _groups(values)

    @model_validator(mode="after")
    def _check_someone(self) -> Deny:
        if not (self.roles or self.users or self.groups):
            raise ValueError(f"the deny {self.name!r} names no one: give roles, users or groups")
        return self

    @model_serializer(mode="wrap")
    def _drop_empty_subjects(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """roles and except_roles stay as they were stored (old versions keep their hash); empty user and group lists go."""
        data = handler(self)
        if not data.get("roles") and (data.get("users") or data.get("groups")):
            data.pop("roles", None)
            if not data.get("except_roles"):
                data.pop("except_roles", None)
        return {k: v for k, v in data.items() if not (k in SUBJECT_FIELDS and v == [])}

    @field_validator("schema_")
    @classmethod
    def _check_schema(cls, value: str) -> str:
        return _name_or_star(value, "schema")

    @field_validator("privileges")
    @classmethod
    def _check_privileges(cls, values: list[str]) -> list[str]:
        return values if values == ["*"] else _privileges(values)


class PolicyContent(_Strict):
    """One version of the policy data: exactly what goes into the bundle."""

    roles: dict[str, list[str]] = Field(default_factory=dict)   # older versions only (doc 14 s16.7, step C)
    grants: list[Grant]
    location_grants: list[LocationGrant]
    denies: list[Deny] = Field(default_factory=list)
    role_sources: dict[str, RoleSource] | None = None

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
            if grant.role is not None and grant.role not in self.roles:
                raise ValueError(f"a grant names the role {grant.role!r}, which is not in roles")
        for role in self.role_sources or {}:
            if role not in self.roles:
                raise ValueError(f"role_sources names the role {role!r}, which is not in roles")
        for deny in self.denies:
            for role in [*deny.roles, *deny.except_roles]:
                if role != "*" and role not in self.roles:
                    raise ValueError(f"the deny {deny.name!r} names the role {role!r}, which is not in roles")
        names = [deny.name for deny in self.denies]
        if len(set(names)) != len(names):
            raise ValueError("two denies have the same name")
        return self

    def to_data(self) -> dict[str, Any]:
        """The whole version as stored (role_sources only when set)."""
        return self.model_dump(mode="json", by_alias=True, exclude_none=True)

    def bundle_data(self, roles: dict[str, list[str]] | None = None, users: dict[str, str] | None = None,
                    groups: dict[str, list[str]] | None = None) -> dict[str, Any]:
        """data.json of the bundle: exactly ROOTS. `roles` replaces the members written in the version, and `users` and
        `groups` are the Keycloak maps of the last snapshot (the sync); without a snapshot they are empty, and a deny that
        names users or groups then applies to everyone it could mean (uc.rego fails closed)."""
        data = self.to_data()   # `roles` is ignored: OPA has no roles since step C (an entry with one gives nothing)
        return {"grants": data["grants"], "location_grants": data["location_grants"], "denies": data.get("denies", []),
                "users": users or {}, "groups": groups or {}}

    def with_role_sources(self, sources: dict[str, RoleSource]) -> PolicyContent:
        return self.model_copy(update={"role_sources": sources})

    def sha256(self) -> str:
        return hashlib.sha256(canonical_json(self.to_data())).hexdigest()


def names_users_or_groups(entry: dict) -> bool:
    """A grant or deny written with Keycloak users or groups (doc 14 s16.7), rather than roles only."""
    return any(entry.get(field) for field in SUBJECT_FIELDS)


def who(entry: dict) -> str:
    """The subjects of a grant, a location grant or a deny, as the pages write them: analyst · user carol · group grp_x."""
    words = [entry["role"]] if entry.get("role") else []
    words += ["everyone" if r == "*" else r for r in entry.get("roles", [])]
    words += ["everyone" if u == "*" else f"user {u}" for u in entry.get("users", [])]
    words += ["everyone" if g == "*" else f"group {g}" for g in entry.get("groups", [])]
    return " · ".join(dict.fromkeys(words)) or "no one"


def excepts(deny: dict) -> str:
    """The exceptions of a deny, as the pages write them ("" when it has none)."""
    words = list(deny.get("except_roles", []))
    words += [f"user {u}" for u in deny.get("except_users", [])] + [f"group {g}" for g in deny.get("except_groups", [])]
    return " · ".join(words)


def canonical_json(value: Any) -> bytes:
    """Keys sorted, no spaces: the form OPA hashes when it checks a signed bundle, and a stable form to compare."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def parse(data: dict[str, Any]) -> PolicyContent:
    """Validate policy data. `bootstrap_admin` and `fixed_denies` are refused: they live in Git only."""
    for key in GIT_ONLY:
        if key in data:
            raise PolicyError(f"{key} cannot be part of the console's policy (it stays in Git)")
    try:
        return PolicyContent.model_validate(data)
    except ValidationError as error:
        raise PolicyError(str(error)) from error


def from_seed(data: dict[str, Any]) -> PolicyContent:
    """The console's part of a full data.json (the seed of version 1): drops `bootstrap_admin`, keeps the bundle roots."""
    unknown = set(data) - set(WRITTEN) - set(GIT_ONLY) - {"role_sources"}
    if unknown:
        raise PolicyError(f"unknown keys in the seed: {sorted(unknown)}")
    return parse({key: data[key] for key in (*WRITTEN, "role_sources") if key in data})

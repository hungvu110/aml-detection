"""Who may do what in MLflow, from the file that Git holds (values `rights` of deploy/helm/mlflow), before the server starts.

It writes with the plugin's own store into the plugin's own database, so that nobody has to be an administrator of MLflow, neither a person nor a machine. After it:
  - each group and machine has the patterns of the file and no others; who left the file has none
  - nobody has a right of their own on a model, as the one that its maker gets: on models the file alone counts
  - nobody has an access token. MLflow gives one to whoever asks, for a year, and it would outlive the day on which Keycloak no longer knows the person

RIGHTS (default /etc/mlflow/rights.json): {"groups": {"grp_analyst": {"experiments": [{"name": "^svc-mlops/", "level": "READ"}, {"name": ".*", "level": "EDIT"}],
"models": "READ"}}, "machines": {...}}. A level alone is for everything; of a list of patterns the first that fits the name counts.
OIDC_USERS_DB_URI: the database of the plugin. Uses calls that the plugin does not promise to keep: its version is pinned, and the end-to-end check runs this file.
"""
import json
import os
import re
import sys

LEVELS = ("READ", "USE", "EDIT", "MANAGE", "NO_PERMISSIONS")
KINDS = {"experiments": "experiment", "models": "registered_model"}


def patterns(given: str | list[dict[str, str]]) -> list[tuple[int, str, str]]:
    """[(priority, pattern, level)]; the lowest priority is tried first."""
    return [(n, one["name"], one["level"]) for n, one in enumerate([{"name": ".*", "level": given}] if isinstance(given, str) else given, 1)]


def check(rights: dict) -> None:
    for holder, given in {**rights["groups"], **rights["machines"]}.items():
        if set(given) != set(KINDS):
            raise SystemExit(f"the rights of {holder} must name {' and '.join(KINDS)}: {given}")
        for _, regex, level in [one for kind in KINDS for one in patterns(given[kind])]:
            re.compile(regex)
            if level not in LEVELS:
                raise SystemExit(f"{holder}: {level} is not one of {', '.join(LEVELS)}")


def exactly(have: list, wanted: list[tuple[int, str, str]], create, delete) -> bool:
    """Whether something changed. What is right already is not touched."""
    left = list(wanted)
    changed = False
    for one in have:
        if (one.priority, one.regex, one.permission) in left:
            left.remove((one.priority, one.regex, one.permission))
        else:
            delete(one.id)
            changed = True
    for priority, regex, level in left:
        create(regex=regex, priority=priority, permission=level)
    return changed or bool(left)


def apply(store, rights: dict) -> list[str]:
    check(rights)
    changed = [f"group {name} made" for name in store.populate_groups(sorted(rights["groups"]))]
    accounts = {user.username for user in store.list_users(all=True)}
    for name in sorted(set(rights["machines"]) - accounts):
        # signs in only with a token of Keycloak; the first one binds the account to its subject
        store.create_user(username=name, display_name=name, is_service_account=True, service_account_source="default")
        changed.append(f"machine {name} made")
    holders = [("group_name", "group_", name, rights["groups"].get(name)) for name in sorted(store.get_groups())]
    holders += [("username", "", name, rights["machines"].get(name)) for name in sorted(accounts | set(rights["machines"]))]
    for key, prefix, name, given in holders:
        for kind, word in KINDS.items():
            def call(what, name=name, key=key, prefix=prefix, word=word, **more):
                return getattr(store, f"{what}_{prefix}{word}_regex_permission{'s' if what == 'list' else ''}")(**{key: name}, **more)
            if exactly(call("list"), patterns(given[kind]) if given else [], lambda **one: call("create", **one), lambda i: call("delete", id=i)):
                changed.append(f"{name}: {kind} {given[kind] if given else 'nothing'}")
    for name in sorted(accounts):
        for own in store.list_registered_model_permissions(name):
            store.delete_registered_model_permission(own.name, name)
            changed.append(f"{name}: no right of their own on the model {own.name}")
        if n := store.delete_user_tokens(name):
            changed.append(f"{name}: {n} access tokens taken back")
    return changed


def main() -> int:
    from mlflow_oidc_auth.sqlalchemy_store import SqlAlchemyStore

    with open(os.environ.get("RIGHTS", "/etc/mlflow/rights.json")) as handle:
        rights = json.load(handle)
    store = SqlAlchemyStore()
    store.init_db(os.environ["OIDC_USERS_DB_URI"])            # makes the tables the first time
    for line in apply(store, rights) or ["nothing to change"]:
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Who may do what in MLflow, from the file that Git holds (values `rights` of deploy/helm/mlflow), before the server starts.

It writes with the plugin's own store into the plugin's own database, so that nobody has to be an administrator of MLflow, neither a person nor a machine. The rights of
the groups and machines in the file become exactly those of the file; what somebody has because they made a thing themselves stays.

RIGHTS (default /etc/mlflow/rights.json): {"groups": {"grp_analyst": {"experiments": "EDIT", "models": "READ"}}, "machines": {"service-account-svc-mlops": {...}}}
OIDC_USERS_DB_URI: the database of the plugin. Uses calls that the plugin does not promise to keep: its version is pinned, and the end-to-end check runs this file.
"""
import json
import os
import sys

LEVELS = ("READ", "USE", "EDIT", "MANAGE", "NO_PERMISSIONS")
KINDS = {"experiments": "experiment", "models": "registered_model"}
ALL = ".*"


def check(rights: dict) -> None:
    for holder, given in {**rights["groups"], **rights["machines"]}.items():
        if set(given) != set(KINDS) or not set(given.values()) <= set(LEVELS):
            raise SystemExit(f"the rights of {holder} must name {' and '.join(KINDS)} with one of {', '.join(LEVELS)}: {given}")


def exactly(have: list, level: str, create, delete) -> bool:
    """One pattern for everything, at this level, and no other. Returns whether something changed."""
    keep = [p for p in have if (p.regex, p.permission) == (ALL, level)][:1]
    for pattern in have:
        if pattern not in keep:
            delete(pattern.id)
    if not keep:
        create()
    return not keep or len(have) > 1


def apply(store, rights: dict) -> list[str]:
    check(rights)
    changed = [f"group {name} made" for name in store.populate_groups(sorted(rights["groups"]))]
    accounts = {user.username for user in store.list_users(all=True)}
    for name in sorted(set(rights["machines"]) - accounts):
        # signs in only with a token of Keycloak; the first one binds the account to its subject
        store.create_user(username=name, display_name=name, is_service_account=True, service_account_source="default")
        changed.append(f"machine {name} made")
    # who left the file loses what it gave; a group keeps its members
    groups = {**dict.fromkeys(sorted(store.get_groups())), **rights["groups"]}
    machines = {**dict.fromkeys(sorted(store.list_usernames(is_service_account=True))), **rights["machines"]}
    for group, given in groups.items():
        for kind, word in KINDS.items():
            have = getattr(store, f"list_group_{word}_regex_permissions")(group)
            delete = lambda i, word=word, group=group: getattr(store, f"delete_group_{word}_regex_permission")(group_name=group, id=i)
            if given is None:
                [delete(p.id) for p in have]
                if have:
                    changed.append(f"{group}: {kind} nothing")
            elif exactly(have, given[kind], lambda: getattr(store, f"create_group_{word}_regex_permission")(group_name=group, regex=ALL, priority=1, permission=given[kind]), delete):
                changed.append(f"{group}: {kind} {given[kind]}")
    for name, given in machines.items():
        for kind, word in KINDS.items():
            have = getattr(store, f"list_{word}_regex_permissions")(name)
            delete = lambda i, word=word, name=name: getattr(store, f"delete_{word}_regex_permission")(username=name, id=i)
            if given is None:
                [delete(p.id) for p in have]
                if have:
                    changed.append(f"{name}: {kind} nothing")
            elif exactly(have, given[kind], lambda: getattr(store, f"create_{word}_regex_permission")(username=name, regex=ALL, priority=1, permission=given[kind]), delete):
                changed.append(f"{name}: {kind} {given[kind]}")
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

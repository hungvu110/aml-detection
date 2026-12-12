#!/usr/bin/env python3
"""Validate everything under deploy/ the way CI does, so a broken change fails before Argo CD sees it.

For every Argo CD Application in deploy/argocd (bootstrap/ and apps/):
  1. the Application itself is sane: project `aml`, chart versions pinned, the repo is allowed by the project;
  2. each Helm source is rendered with `helm template` at the pinned version and with the values files named in
     the Application, and the result is checked with kubeconform;
  3. for third-party charts, `upstream-values.yaml` next to the values file is byte-identical to
     `helm show values` at the pinned version (so the "untouched defaults" file cannot drift or be edited).

Run: uv run --with pyyaml python deploy/scripts/validate.py   (needs helm; kubeconform is used when installed,
and is mandatory with --require-kubeconform, which CI passes).
"""
from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
ARGO_DIR = ROOT / "deploy" / "argocd"
SEMVER = re.compile(r"^\d+\.\d+\.\d+")
CRD_SCHEMAS = (
    "https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/"
    "{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
)

_repo_names: dict[str, str] = {}


def run(cmd: list[str], stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, input=stdin, capture_output=True, text=True, check=False)


def repo_alias(url: str) -> str:
    """Add the Helm repo once and return its local alias."""
    if url not in _repo_names:
        alias = f"aml-validate-{len(_repo_names)}"
        done = run(["helm", "repo", "add", alias, url, "--force-update"])
        if done.returncode:
            raise RuntimeError(f"helm repo add {url}: {done.stderr.strip()}")
        _repo_names[url] = alias
    return _repo_names[url]


def load_docs(path: Path) -> list[dict]:
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


def resolve_value_file(ref: str, chart_path: str | None) -> Path:
    """`$values/x` is relative to the repo root; a plain path is relative to the chart directory."""
    target = ROOT / ref.removeprefix("$values/") if ref.startswith("$values/") else (ROOT / (chart_path or "") / ref)
    target = target.resolve()
    if ROOT not in target.parents:
        raise ValueError(f"values file escapes the repo: {ref}")
    if not target.is_file():
        raise FileNotFoundError(f"values file not found: {ref} -> {target.relative_to(ROOT)}")
    return target


def kubeconform(manifests: str, strict: bool, label: str, errors: list[str]) -> None:
    if not shutil.which("kubeconform"):
        return
    cmd = ["kubeconform", "-summary", "-ignore-missing-schemas", "-schema-location", "default",
           "-schema-location", CRD_SCHEMAS, "-"]
    if strict:
        cmd.insert(1, "-strict")
    done = run(cmd, stdin=manifests)
    if done.returncode:
        errors.append(f"{label}: kubeconform failed\n{done.stdout.strip()}\n{done.stderr.strip()}")


def project_of(app: dict, projects: dict[str, dict], errors: list[str]) -> dict | None:
    """The AppProject spec of an Application; its destination namespace must be allowed by that project."""
    name = app["metadata"]["name"]
    spec = app["spec"]
    project = projects.get(spec.get("project"))
    if project is None:
        errors.append(f"{name}: project {spec.get('project')!r} is not defined in deploy/argocd/bootstrap/project.yaml")
        return None
    allowed_ns = {d["namespace"] for d in project.get("destinations", [])}
    dest_ns = spec["destination"]["namespace"]
    if dest_ns not in allowed_ns:
        errors.append(f"{name}: project {spec['project']} may not deploy to namespace {dest_ns} (allowed: {sorted(allowed_ns)})")
    return project


def check_sources(app: dict, projects: dict[str, dict], errors: list[str]) -> None:
    name = app["metadata"]["name"]
    spec = app["spec"]
    sources = spec.get("sources") or [spec["source"]]
    project = project_of(app, projects, errors)
    if project is None:
        return
    allowed_repos = set(project["sourceRepos"])
    has_ref = any(s.get("ref") == "values" for s in sources)
    dest_ns = spec["destination"]["namespace"]
    for src in sources:
        if src["repoURL"] not in allowed_repos:
            errors.append(f"{name}: repo {src['repoURL']} is not in the sourceRepos of project {spec['project']}")
        if "chart" in src:
            if not SEMVER.match(str(src.get("targetRevision", ""))):
                errors.append(f"{name}: chart {src['chart']} must pin a version, got {src.get('targetRevision')!r}")
            render_chart(name, src, has_ref, dest_ns, errors)
        elif "path" in src:
            render_path(name, src, dest_ns, errors)


def helm_values_args(src: dict, chart_path: str | None) -> list[str]:
    args: list[str] = []
    for ref in src.get("helm", {}).get("valueFiles", []):
        args += ["-f", str(resolve_value_file(ref, chart_path))]
    return args


def render_chart(name: str, src: dict, has_ref: bool, ns: str, errors: list[str]) -> None:
    release = src.get("helm", {}).get("releaseName", name)
    if src["repoURL"].startswith("http"):
        chart_ref = f"{repo_alias(src['repoURL'])}/{src['chart']}"
    else:  # an OCI registry, written without the scheme as Argo CD wants it (registry-1.docker.io/unitycatalog)
        chart_ref = f"oci://{src['repoURL']}/{src['chart']}"
    version = str(src["targetRevision"])
    try:
        values_args = helm_values_args(src, None)
    except (ValueError, FileNotFoundError) as exc:
        errors.append(f"{name}: {exc}")
        return
    if values_args and not has_ref:
        errors.append(f"{name}: valueFiles use $values but no source has `ref: values`")
    done = run(["helm", "template", release, chart_ref, "--version", version, "-n", ns, "--include-crds", *values_args])
    if done.returncode:
        errors.append(f"{name}: helm template failed\n{done.stderr.strip()}")
        return
    kubeconform(done.stdout, strict=False, label=f"{name} (rendered {chart_ref} {version})", errors=errors)
    check_upstream_defaults(name, src, chart_ref, version, errors)


def check_upstream_defaults(name: str, src: dict, chart_ref: str, version: str, errors: list[str]) -> None:
    for ref in src.get("helm", {}).get("valueFiles", []):
        upstream = resolve_value_file(ref, None).with_name("upstream-values.yaml")
        if not upstream.is_file():
            errors.append(f"{name}: {upstream.relative_to(ROOT)} is missing (helm show values {chart_ref} --version {version})")
            continue
        shown = run(["helm", "show", "values", chart_ref, "--version", version])
        if shown.returncode:
            errors.append(f"{name}: helm show values failed\n{shown.stderr.strip()}")
        elif shown.stdout != upstream.read_text():
            errors.append(
                f"{name}: {upstream.relative_to(ROOT)} differs from `helm show values {chart_ref} --version {version}`; "
                "it must stay the untouched upstream defaults (regenerate it after a version bump, do not edit it)"
            )


def render_manifests(name: str, rel_path: str, directory: Path, errors: list[str]) -> None:
    """A path without Chart.yaml is a directory of plain manifests (Argo CD reads every *.yaml in it)."""
    files = sorted(directory.glob("*.yaml"))
    if not files:
        errors.append(f"{name}: {rel_path} has neither Chart.yaml nor *.yaml files")
        return
    docs = [doc for f in files for doc in load_docs(f)]
    kubeconform("---\n".join(yaml.safe_dump(d) for d in docs), strict=True, label=f"{name} (manifests {rel_path})", errors=errors)


def render_path(name: str, src: dict, ns: str, errors: list[str]) -> None:
    chart_dir = ROOT / src["path"]
    if not (chart_dir / "Chart.yaml").is_file():
        render_manifests(name, src["path"], chart_dir, errors)
        return
    try:
        values_args = helm_values_args(src, src["path"])
    except (ValueError, FileNotFoundError) as exc:
        errors.append(f"{name}: {exc}")
        return
    release = src.get("helm", {}).get("releaseName", name)
    lint = run(["helm", "lint", str(chart_dir), *values_args])
    if lint.returncode:
        errors.append(f"{name}: helm lint failed\n{lint.stdout.strip()}")
    done = run(["helm", "template", release, str(chart_dir), "-n", ns, *values_args])
    if done.returncode:
        errors.append(f"{name}: helm template failed\n{done.stderr.strip()}")
        return
    kubeconform(done.stdout, strict=True, label=f"{name} (chart {src['path']})", errors=errors)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--require-kubeconform", action="store_true", help="fail when kubeconform is not installed")
    args = parser.parse_args()
    if not shutil.which("helm"):
        print("helm is required", file=sys.stderr)
        return 2
    if args.require_kubeconform and not shutil.which("kubeconform"):
        print("kubeconform is required (--require-kubeconform)", file=sys.stderr)
        return 2

    errors: list[str] = []
    projects = {d["metadata"]["name"]: d["spec"] for d in load_docs(ARGO_DIR / "bootstrap" / "project.yaml") if d["kind"] == "AppProject"}

    argo_files = sorted(ARGO_DIR.glob("*/*.yaml"))
    apps = []
    for path in argo_files:
        for doc in load_docs(path):
            kubeconform(yaml.safe_dump(doc), strict=True, label=str(path.relative_to(ROOT)), errors=errors)
            if doc.get("kind") == "Application":
                apps.append(doc)

    root_path = next(d for d in apps if d["metadata"]["name"] == "root")["spec"]["source"]["path"]
    on_disk = {d["metadata"]["name"] for p in (ROOT / root_path).glob("*.yaml") for d in load_docs(p)}
    print(f"applications under {root_path}: {', '.join(sorted(on_disk))}")

    for app in apps:
        if app["metadata"]["name"] == "root":
            project_of(app, projects, errors)
        else:
            check_sources(app, projects, errors)

    if errors:
        print(f"\n{len(errors)} problem(s):", file=sys.stderr)
        for err in errors:
            print(f"- {err}", file=sys.stderr)
        return 1
    print(f"ok: {len(apps) - 1} applications validated (kubeconform {'on' if shutil.which('kubeconform') else 'skipped'})")
    return 0


if __name__ == "__main__":
    sys.exit(main())

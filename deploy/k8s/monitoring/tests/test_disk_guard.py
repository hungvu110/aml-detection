"""Tests of the script inside deploy/k8s/monitoring/disk-guard.yaml (run: python3 -m unittest discover -s deploy/k8s/monitoring/tests).

The script is read out of the ConfigMap and run as a module. The HTTP calls are a fake that records them, so no cluster is needed.
"""
import types
import unittest
from pathlib import Path

import yaml

MANIFEST = Path(__file__).resolve().parents[1] / "disk-guard.yaml"
DOCUMENTS = list(yaml.safe_load_all(MANIFEST.read_text()))
SCRIPT = next(d for d in DOCUMENTS if d["kind"] == "ConfigMap")["data"]["disk_guard.py"]
CRONJOB = next(d for d in DOCUMENTS if d["kind"] == "CronJob")
guard = types.ModuleType("disk_guard")
exec(compile(SCRIPT, "disk_guard.py", "exec"), guard.__dict__)

ENV = {"PROMETHEUS_URL": "http://prom", "KEYCLOAK_TOKEN_URL": "http://kc/token", "AIRFLOW_URL": "http://airflow", "CLIENT_ID": "airflow-disk-guard",
       "CLIENT_SECRET": "not-a-real-secret", "POOL": "spark", "HOST_MIN_BYTES": "25e9", "VM_MIN_BYTES": "36e9"}


class FakeHttp:
    """Answers Prometheus with the two free spaces given (None: no series), Keycloak and Airflow with tokens, the pool with `slots`."""

    def __init__(self, host, vm, slots=1, fail=None):
        self.host, self.vm, self.slots, self.fail, self.calls = host, vm, slots, fail, []

    def __call__(self, method, url, form=None, data=None, token=None):
        self.calls.append((method, url, form, data, token))
        if self.fail and self.fail in url:
            raise OSError("connection refused")
        if url.startswith("http://prom"):
            value = self.host if "host-node" in url else self.vm
            return {"data": {"result": [] if value is None else [{"value": [0, str(value)]}]}}
        if url == "http://kc/token":
            return {"access_token": "keycloak-token"}
        if url == "http://airflow/auth/token":
            return {"access_token": "airflow-token"}
        if method == "GET" and "/api/v2/pools/" in url:
            return {"name": "spark", "slots": self.slots, "include_deferred": False}
        if method == "PATCH":
            return {"name": "spark", "slots": data["slots"]}
        raise AssertionError(f"unexpected call {method} {url}")

    def writes(self):
        return [c for c in self.calls if c[0] == "PATCH"]


def run(http):
    lines = []
    code = guard.main(env=ENV, http=http, out=lines.append)
    return code, lines


class DecideTest(unittest.TestCase):
    def test_enough_space_on_both_disks_is_no_reason(self):
        self.assertIsNone(guard.decide(40e9, 60e9, 25e9, 36e9))

    def test_a_low_laptop_disk_is_a_reason(self):
        self.assertIn("laptop disk", guard.decide(20e9, 60e9, 25e9, 36e9))

    def test_a_low_vm_disk_is_a_reason(self):
        self.assertIn("VM disk", guard.decide(40e9, 30e9, 25e9, 36e9))


class GuardTest(unittest.TestCase):
    def test_nothing_is_written_while_the_disks_are_fine(self):
        http = FakeHttp(host=40e9, vm=60e9)
        code, lines = run(http)
        self.assertEqual(code, 0)
        self.assertEqual(http.writes(), [])
        self.assertTrue(all(c[1].startswith("http://prom") for c in http.calls))  # it does not even sign in
        self.assertIn("fine", lines[0])

    def test_a_low_disk_sets_the_pool_to_zero_and_only_to_zero(self):
        http = FakeHttp(host=20e9, vm=60e9, slots=1)
        code, lines = run(http)
        self.assertEqual(code, 0)
        self.assertEqual(len(http.writes()), 1)
        method, url, _, data, token = http.writes()[0]
        self.assertEqual((url, data, token), ("http://airflow/api/v2/pools/spark?update_mask=slots", {"name": "spark", "slots": 0, "include_deferred": False}, "airflow-token"))
        self.assertIn("1 -> 0", lines[0])

    def test_a_pool_already_at_zero_is_left_alone(self):
        http = FakeHttp(host=20e9, vm=60e9, slots=0)
        code, lines = run(http)
        self.assertEqual((code, http.writes()), (0, []))
        self.assertIn("already 0", lines[0])

    def test_it_signs_in_with_its_own_client_and_exchanges_the_keycloak_token(self):
        http = FakeHttp(host=20e9, vm=60e9)
        run(http)
        keycloak = next(c for c in http.calls if c[1] == "http://kc/token")
        self.assertEqual(keycloak[2]["grant_type"], "client_credentials")
        self.assertEqual(keycloak[2]["client_id"], "airflow-disk-guard")
        exchange = next(c for c in http.calls if c[1] == "http://airflow/auth/token")
        self.assertEqual(exchange[3], {"grant_type": guard.JWT_BEARER, "assertion": "keycloak-token"})

    def test_a_missing_measure_fails_loudly_and_writes_nothing(self):
        http = FakeHttp(host=None, vm=60e9)
        code, lines = run(http)
        self.assertEqual((code, http.writes()), (1, []))
        self.assertIn("missing", lines[0])

    def test_prometheus_down_fails_loudly(self):
        code, lines = run(FakeHttp(host=40e9, vm=60e9, fail="http://prom"))
        self.assertEqual(code, 1)
        self.assertIn("cannot read Prometheus", lines[0])

    def test_a_failed_sign_in_fails_loudly_without_writing(self):
        http = FakeHttp(host=20e9, vm=60e9, fail="http://kc/token")
        code, lines = run(http)
        self.assertEqual((code, http.writes()), (1, []))
        self.assertIn("could not stop the pool", lines[0])

    def test_the_secret_is_never_printed(self):
        for http in (FakeHttp(20e9, 60e9), FakeHttp(20e9, 60e9, fail="http://kc/token"), FakeHttp(40e9, 60e9)):
            _, lines = run(http)
            self.assertNotIn(ENV["CLIENT_SECRET"], " ".join(lines))


class ManifestTest(unittest.TestCase):
    def pod(self):
        return CRONJOB["spec"]["jobTemplate"]["spec"]["template"]["spec"]

    def test_the_secret_comes_from_a_kubernetes_secret_and_not_from_the_manifest(self):
        env = {e["name"]: e for e in self.pod()["containers"][0]["env"]}
        self.assertEqual(env["CLIENT_SECRET"]["valueFrom"]["secretKeyRef"], {"name": "airflow-disk-guard", "key": "clientSecret"})
        self.assertNotIn("value", env["CLIENT_SECRET"])

    def test_the_job_cannot_reach_the_kubernetes_api_write_its_disk_or_overlap(self):
        pod = self.pod()
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertTrue(pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"])
        self.assertEqual(CRONJOB["spec"]["concurrencyPolicy"], "Forbid")

    def test_the_thresholds_match_the_alerts(self):
        env = {e["name"]: e.get("value") for e in self.pod()["containers"][0]["env"]}
        self.assertEqual(float(env["HOST_MIN_BYTES"]), 25e9)
        # The VM line must stay above the line where kubelet evicts pods: 15% of the 228 GiB VM disk (bytes, not GB).
        self.assertGreater(float(env["VM_MIN_BYTES"]), 0.15 * 228 * 2**30)


if __name__ == "__main__":
    unittest.main()

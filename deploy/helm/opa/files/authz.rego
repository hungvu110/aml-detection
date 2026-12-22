# What the API of OPA itself accepts. Without this, any pod that reaches port 8181 could PUT a new policy into the package aml.uc
# (adding an `allow` rule is enough) or replace data.json, and so decide who reads the labels. Only the one question that Unity
# Catalog asks is allowed (and /health for the probes); the policy and the data come from the ConfigMap, nowhere else.
# Needs --authentication=token --authorization=basic (the token is not used: nothing here depends on who asks).
package system.authz

import rego.v1

default allow := false

allow if {
	input.method == "POST"
	input.path == ["v1", "data", "aml", "uc", "decision"]
}

# The probes of Kubernetes (on the diagnostic port) go through this policy too; a refused request is answered 401.
allow if {
	input.method == "GET"
	input.path == ["health"]
}

# The metrics for Prometheus (deploy/k8s/monitoring/monitors-apps.yaml). They hold request counts, latencies and Go runtime numbers: no policy, no data,
# no decision input. GET only: nothing can be changed through this path. Read from the diagnostic port (8282) next to /health.
allow if {
	input.method == "GET"
	input.path == ["metrics"]
}

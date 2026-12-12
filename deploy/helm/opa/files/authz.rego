# What the API of OPA itself accepts. Without this, any pod that reaches port 8181 could PUT a new policy into the package aml.uc
# (adding an `allow` rule is enough) or replace data.json, and so decide who reads the labels. Only the one question that Unity
# Catalog asks is allowed; the policy and the data come from the ConfigMap, nowhere else.
# Needs --authentication=token --authorization=basic (the token is not used: nothing here depends on who asks).
package system.authz

import rego.v1

default allow := false

allow if {
	input.method == "POST"
	input.path == ["v1", "data", "aml", "uc", "decision"]
}

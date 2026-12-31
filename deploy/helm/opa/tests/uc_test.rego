# opa test deploy/helm/opa/files deploy/helm/opa/tests -v     (CI runs it too: workflow deploy)
# They read the real data.json, so a change of the data that breaks a rule of doc 06 fails here.
package aml.uc_test

import rego.v1

import data.aml.uc

catalog(name) := {"id": "c", "type": "CATALOG", "name": name, "parents": []}

schema(cat, name) := {"id": "s", "type": "SCHEMA", "name": name, "parents": [{"id": "c", "type": "CATALOG", "name": cat}]}

table(cat, sch, name) := {
	"id": "t", "type": "TABLE", "name": name,
	"parents": [{"id": "s", "type": "SCHEMA", "name": sch}, {"id": "c", "type": "CATALOG", "name": cat}],
}

ask(email, privilege, resource) := answer if {
	answer := uc.decision.allow with input as {
		"principal": {"id": "u", "email": email},
		"privilege": privilege,
		"resource": resource,
	}
}

# The hard condition of the project: svc-detect cannot read labels (doc 06 s4.2, test T2).
test_svc_detect_cannot_see_the_labels_catalog if not ask("svc-detect@aml.local", "USE_CATALOG", catalog("aml_labels"))

test_svc_detect_cannot_select_labels if not ask("svc-detect@aml.local", "SELECT", table("aml_labels", "labels", "alert_label"))

test_svc_detect_reads_silver if {
	ask("svc-detect@aml.local", "USE_CATALOG", catalog("aml_ibm"))
	ask("svc-detect@aml.local", "USE_SCHEMA", schema("aml_ibm", "silver"))
	ask("svc-detect@aml.local", "SELECT", table("aml_ibm", "silver", "transaction"))
}

test_svc_detect_cannot_write_silver if not ask("svc-detect@aml.local", "MODIFY", table("aml_ibm", "silver", "transaction"))

test_svc_detect_writes_features if ask("svc-detect@aml.local", "MODIFY", table("aml_amlgentex", "features", "account_daily"))

# UC1, UC3 and UC4 (doc 06 s4.2): it writes its tiers, its alerts and its hits, which takes SELECT and MODIFY together; it reads nothing else of gold
test_svc_detect_writes_its_alerts_and_hits if {
	every name in ["customer_risk_daily", "alert_raw", "graph_pattern_hit"] {
		every privilege in ["SELECT", "MODIFY"] {
			ask("svc-detect@aml.local", privilege, table("aml_amlgentex", "gold", name))
		}
	}
	not ask("svc-detect@aml.local", "SELECT", table("aml_amlgentex", "gold", "screening_hit"))
	# what UC1 needs of the customer is copied without the name, and the table with the names stays closed
	ask("svc-detect@aml.local", "SELECT", table("aml_amlgentex", "features", "account_profile"))
	not ask("svc-detect@aml.local", "SELECT", table("aml_amlgentex", "silver", "account_ext"))
}

# UC6: svc-eval writes its totals, and neither a label nor anything that UC5 or a detection reads. That it reads the labels is a grant made in the console
test_svc_eval_writes_its_totals_and_nothing_it_measures if {
	ask("svc-eval@aml.local", "SELECT", table("aml_amlgentex", "features", "account_daily_agg"))
	every name in ["rule_performance", "typology_coverage", "fp_by_normal_pattern", "screening_performance", "threshold_experiment"] {
		every privilege in ["SELECT", "MODIFY"] {
			ask("svc-eval@aml.local", privilege, table("aml_amlgentex", "gold", name))
		}
	}
	every name in ["alert_raw", "graph_pattern_hit", "screening_hit"] {
		not ask("svc-eval@aml.local", "MODIFY", table("aml_amlgentex", "gold", name))
	}
	not ask("svc-eval@aml.local", "MODIFY", table("aml_labels", "amlgentex", "txn_label"))
	# the threshold test runs the rules again, on the transactions and without a customer
	ask("svc-eval@aml.local", "SELECT", table("aml_amlgentex", "silver", "transaction"))
	not ask("svc-eval@aml.local", "MODIFY", table("aml_amlgentex", "silver", "transaction"))
	not ask("svc-eval@aml.local", "SELECT", table("aml_amlgentex", "silver", "account"))
	not ask("svc-eval@aml.local", "SELECT", table("aml_amlgentex", "silver", "account_ext"))
}

# UC2: svc-pipeline loads the list and nothing else of the shared catalogue; svc-screen writes its hits and reads no other table of gold
test_svc_pipeline_writes_the_watchlist_only if {
	ask("svc-pipeline@aml.local", "MODIFY", table("aml_shared", "reference", "watchlist_entity"))
	not ask("svc-pipeline@aml.local", "MODIFY", table("aml_shared", "reference", "fx_rate"))
	not ask("svc-pipeline@aml.local", "MODIFY", table("aml_shared", "config", "rule_config"))
}

test_svc_screen_writes_its_hits if {
	every privilege in ["SELECT", "MODIFY"] {
		ask("svc-screen@aml.local", privilege, table("aml_ibm", "gold", "screening_hit"))
	}
	not ask("svc-screen@aml.local", "SELECT", table("aml_ibm", "gold", "alert_raw"))
	not ask("svc-screen@aml.local", "MODIFY", table("aml_shared", "reference", "watchlist_entity"))
}

test_svc_detect_cannot_read_the_cases if not ask("svc-detect@aml.local", "SELECT", table("aml_amlgentex", "gold", "aml_case"))

test_svc_detect_cannot_reach_a_schema_it_has_no_right_on if not ask("svc-detect@aml.local", "USE_SCHEMA", schema("aml_ibm", "bronze"))

# One catalog is not another (doc 06 T19 for the catalog part).
test_rights_on_one_catalog_do_not_leak_to_another if not ask("svc-detect@aml.local", "SELECT", table("aml_other", "silver", "transaction"))

test_analyst_reads_labels if ask("analyst1@aml.local", "SELECT", table("aml_labels", "labels", "alert_label"))

test_analyst_cannot_read_bronze if not ask("analyst1@aml.local", "SELECT", table("aml_ibm", "bronze", "transaction_raw"))

test_validator_reads_labels if ask("validator1@aml.local", "SELECT", table("aml_labels", "labels", "alert_label"))

test_investigator_has_no_lakehouse_column if {
	not ask("investigator1@aml.local", "USE_CATALOG", catalog("aml_ibm"))
	not ask("investigator1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case"))
}

test_admin_browses_but_does_not_read if {
	ask("admin1@aml.local", "BROWSE", catalog("aml_labels"))
	not ask("admin1@aml.local", "USE_CATALOG", catalog("aml_labels"))
	not ask("admin1@aml.local", "SELECT", table("aml_labels", "labels", "alert_label"))
}

test_auditor_reads_gold_not_labels if {
	ask("auditor1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case"))
	not ask("auditor1@aml.local", "SELECT", table("aml_labels", "labels", "alert_label"))
}

test_nobody_but_the_bootstrap_admin_owns_anything if {
	not ask("analyst1@aml.local", "OWNER", catalog("aml_ibm"))
	not ask("svc-pipeline@aml.local", "MANAGE", catalog("aml_ibm"))
	not ask("svc-pipeline@aml.local", "CREATE_CATALOG", {"id": "m", "type": "METASTORE", "parents": []})
}

test_bootstrap_admin_may_do_everything if ask("admin", "OWNER", {"id": "m", "type": "METASTORE", "parents": []})

test_unknown_user_gets_nothing if not ask("stranger@example.com", "USE_CATALOG", catalog("aml_ibm"))

test_svc_history_has_no_catalog_right if not ask("svc-history@aml.local", "USE_CATALOG", catalog("aml_ibm"))

test_a_decision_is_always_a_boolean if is_boolean(uc.decision.allow) with input as {"principal": {"email": "x"}, "privilege": "SELECT", "resource": {"type": "TABLE", "parents": []}}

# The identity that creates tables from the contracts (dags/schema_apply.py): it may create and see tables, never read or change rows.
external(name) := {"id": "e", "type": "EXTERNAL_LOCATION", "name": name, "parents": []}

test_svc_schema_creates_tables_from_the_contracts if {
	ask("svc-schema@aml.local", "USE_CATALOG", catalog("aml_ibm"))
	ask("svc-schema@aml.local", "USE_SCHEMA", schema("aml_ibm", "bronze"))
	ask("svc-schema@aml.local", "CREATE_TABLE", schema("aml_ibm", "bronze"))
	ask("svc-schema@aml.local", "CREATE_EXTERNAL_TABLE", external("aml-bronze"))
	ask("svc-schema@aml.local", "READ_METADATA", table("aml_labels", "ibm", "txn_label"))
}

test_svc_schema_cannot_read_or_change_data if {
	not ask("svc-schema@aml.local", "SELECT", table("aml_labels", "ibm", "txn_label"))
	not ask("svc-schema@aml.local", "SELECT", table("aml_ibm", "bronze", "trans"))
	not ask("svc-schema@aml.local", "MODIFY", table("aml_ibm", "bronze", "trans"))
	not ask("svc-schema@aml.local", "CREATE_CATALOG", {"id": "m", "type": "METASTORE", "parents": []})
	not ask("svc-schema@aml.local", "OWNER", catalog("aml_ibm"))
}

test_nobody_else_puts_a_table_on_a_storage_location if {
	not ask("svc-pipeline@aml.local", "CREATE_EXTERNAL_TABLE", external("aml-bronze"))
	not ask("analyst1@aml.local", "CREATE_EXTERNAL_TABLE", external("aml-lake"))
	not ask("svc-schema@aml.local", "CREATE_EXTERNAL_TABLE", external("aml-unknown"))
}

# The quality gate of the jobs records its results in aml_analysis.dq (doc 08 s8.6), and only there in that catalog.
test_svc_pipeline_records_quality_results if {
	ask("svc-pipeline@aml.local", "USE_CATALOG", catalog("aml_analysis"))
	ask("svc-pipeline@aml.local", "USE_SCHEMA", schema("aml_analysis", "dq"))
	ask("svc-pipeline@aml.local", "SELECT", table("aml_analysis", "dq", "dq_result"))
	ask("svc-pipeline@aml.local", "MODIFY", table("aml_analysis", "dq", "dq_result"))
}

test_svc_pipeline_cannot_write_the_other_schemas_of_the_analysis_catalog if {
	not ask("svc-pipeline@aml.local", "MODIFY", table("aml_analysis", "reporting", "any_view"))
	not ask("svc-pipeline@aml.local", "MODIFY", table("aml_analysis", "evaluation", "cross_domain_eval"))
}

# The silver job reads bronze and replaces silver tables; Unity Catalog asks SELECT to find a table, even to write it (seen on 19 Dec 2026: 403 on getTable).
test_svc_pipeline_reads_and_writes_silver if {
	ask("svc-pipeline@aml.local", "SELECT", table("aml_ibm", "silver", "account"))
	ask("svc-pipeline@aml.local", "MODIFY", table("aml_amlgentex", "silver", "account_ext"))
}

# The features job reads its own tables (the counterparty state, and the daily totals for the windows) and replaces their days; Unity Catalog asks
# SELECT to find a table even to write it. Decided on 23 Dec 2026 (doc 06 s4.2).
test_svc_pipeline_reads_and_writes_features if {
	ask("svc-pipeline@aml.local", "SELECT", table("aml_ibm", "features", "account_counterparty"))
	ask("svc-pipeline@aml.local", "MODIFY", table("aml_amlgentex", "features", "account_daily_agg"))
}

# The label job (silver `txn_label` and the like) replaces label tables, and Unity Catalog asks SELECT to find them; only svc-pipeline and the readers of
# doc 06 have any right on aml_labels, and the identities that build features have none.
test_svc_pipeline_reads_and_writes_the_label_tables if {
	ask("svc-pipeline@aml.local", "SELECT", table("aml_labels", "ibm", "txn_label"))
	ask("svc-pipeline@aml.local", "MODIFY", table("aml_labels", "amlgentex", "txn_label"))
}

test_svc_detect_still_cannot_read_the_label_tables if not ask("svc-detect@aml.local", "SELECT", table("aml_labels", "ibm", "txn_label"))

test_svc_detect_still_cannot_write_the_quality_results if not ask("svc-detect@aml.local", "MODIFY", table("aml_analysis", "dq", "dq_result"))

# The console's lookup identity (doc 14 s9) finds every name, through any deny, and nothing more.
test_the_console_lookup_browses_every_catalog_schema_and_table if {
	ask("access-console@aml.local", "BROWSE", catalog("aml_labels"))
	ask("access-console@aml.local", "BROWSE", schema("aml_ibm", "bronze"))
	ask("access-console@aml.local", "BROWSE", table("aml_amlgentex", "bronze", "tx_log"))
}

test_the_console_lookup_reads_and_uses_nothing if {
	not ask("access-console@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
	not ask("access-console@aml.local", "READ_METADATA", table("aml_ibm", "gold", "alert"))
	not ask("access-console@aml.local", "USE_CATALOG", catalog("aml_ibm"))
	not ask("access-console@aml.local", "USE_SCHEMA", schema("aml_ibm", "gold"))
	not ask("access-console@aml.local", "MODIFY", table("aml_labels", "ibm", "txn_label"))
	not ask("access-console@aml.local", "BROWSE", {"id": "m", "type": "METASTORE", "name": "metastore", "parents": []})
	not ask("access-console@aml.local", "CREATE_EXTERNAL_TABLE", {"id": "e", "type": "EXTERNAL_LOCATION", "name": "aml-lake", "parents": []})
}

test_the_console_lookup_is_not_hidden_by_a_deny_for_everyone if {
	ask("access-console@aml.local", "BROWSE", catalog("aml_ibm")) with data.denies as [
		{"name": "all", "users": ["*"], "catalogs": ["*"], "schema": "*", "privileges": ["*"]},
	]
}

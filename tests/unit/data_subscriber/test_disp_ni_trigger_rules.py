"""Pin the DISP-NI forward trigger-rule wiring in conf/sds/rules/user_rules.json.

These are config-semantics tests: a silent revert of the rule JSON would otherwise only surface as forward DISP-NI
jobs that never fire, or fire twice, on a cluster. The rules mirror DISP-S1's: a new GSLC and a new compressed GSLC
start the k-cycle evaluator, and a state config that is complete, final and not superseded starts the forward job.
"""

import fnmatch
import json
import os

import pytest

RULES_PATH = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "conf", "sds", "rules",
                                           "user_rules.json"))

EVALUATOR_JOB = "hysds-io-disp_ni_k_cycle_evaluator:__TAG__"
STATE_CONFIG_INDEX = "grq_1_disp_ni-kcycle-state-config-2026.12"
STATE_CONFIG = {"dataset_type": "disp_ni-kcycle-state-config", "dataset": "disp_ni-kcycle-state-config",
                "metadata": {"frame_id": 26410, "is_complete": True, "compressed_gslc_final": True}}


def rules_by_name():
    with open(RULES_PATH) as f:
        return {rule["rule_name"]: rule for rule in json.load(f)["grq"]}


def field(doc, path):
    value = doc
    for part in path.removesuffix(".keyword").split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value


def matches(query, doc):
    """Evaluate the query DSL subset the user rules use against one document."""
    if "bool" in query:
        b = query["bool"]
        return (all(matches(q, doc) for q in b.get("must", []) + b.get("filter", []))
                and not any(matches(q, doc) for q in b.get("must_not", [])))
    if "term" in query:
        (path, value), = query["term"].items()
        return str(field(doc, path)).lower() == str(value).lower()
    if "exists" in query:
        return field(doc, query["exists"]["field"]) is not None
    raise AssertionError(f"query clause not modelled: {query}")


def fired(index, doc):
    """Names of the enabled grq rules a dataset published into index would trigger."""
    return [name for name, rule in rules_by_name().items()
            if rule.get("enabled") and any(fnmatch.fnmatchcase(index, p.strip())
                                           for p in rule["index_pattern"].split(","))
            and matches(json.loads(rule["query_string"]), doc)]


def state_config(**metadata):
    return {**STATE_CONFIG, "metadata": {**STATE_CONFIG["metadata"], **metadata}}


def test_a_new_gslc_starts_the_k_cycle_evaluator():
    gslc = {"dataset_type": "L2_GSLC_NI", "dataset": "L2_GSLC_NI", "metadata": {"frame_id": 26410}}

    assert fired("grq_1_l2_gslc_ni-2026.12", gslc) == ["trigger-disp_ni_k_cycle_evaluator"]


def test_a_new_compressed_gslc_re_checks_the_frames_waiting_state_configs():
    compressed = {"dataset_type": "L2_GSLC_COMPRESSED", "dataset": "L2_GSLC_COMPRESSED", "metadata": {"frame_id": 26410}}

    assert fired("grq_1_l2_gslc_compressed-2026.12", compressed) == ["trigger-disp_ni_k_cycle_evaluator_on_cgslc"]


def test_both_evaluator_rules_run_the_same_job_on_the_evaluator_queue():
    rules = rules_by_name()

    for name in ("trigger-disp_ni_k_cycle_evaluator", "trigger-disp_ni_k_cycle_evaluator_on_cgslc"):
        assert rules[name]["job_type"] == EVALUATOR_JOB
        assert rules[name]["job_spec"] == "job-disp_ni_k_cycle_evaluator:__TAG__"
        assert rules[name]["queue"] == "opera-job_worker-evaluator"


def test_a_ready_state_config_starts_the_forward_job_on_its_own_queue():
    assert fired(STATE_CONFIG_INDEX, state_config()) == ["trigger-SCIFLO_L3_DISP_NI"]

    rule = rules_by_name()["trigger-SCIFLO_L3_DISP_NI"]
    assert rule["job_type"] == "hysds-io-SCIFLO_L3_DISP_NI:__TAG__"
    assert rule["queue"] == "opera-job_worker-sciflo-l3_disp_ni"


@pytest.mark.parametrize("not_ready", [
    {"is_complete": False},
    {"compressed_gslc_final": False},
    {"superseded_by": "historical_processing"},
    {"superseded_by": "existing_cgslc"},
], ids=["incomplete", "compressed-gslcs-not-locked-in", "historical-date", "compressed-gslc-exists"])
def test_a_state_config_that_is_not_ready_starts_nothing(not_ready):
    assert fired(STATE_CONFIG_INDEX, state_config(**not_ready)) == []


def test_a_state_config_does_not_start_the_evaluator_again():
    # The evaluator writes state configs: a rule on them would loop
    assert not any(name for name in fired(STATE_CONFIG_INDEX, state_config())
                   if rules_by_name()[name]["job_type"] == EVALUATOR_JOB)


def test_there_is_no_per_date_evaluator_rule():
    # A DISP-NI date is one GSLC, so there is no per-date state config for a rule to evaluate
    assert "trigger-disp_ni_cycle_evaluator" not in rules_by_name()


def test_the_forward_job_rule_does_not_gate_on_large_gap():
    # large_gap is informational only: flag, never block
    assert "large_gap" not in rules_by_name()["trigger-SCIFLO_L3_DISP_NI"]["query_string"]


def test_the_new_rules_enable_dedup():
    # Mozart stores enable_dedup: null when Figaro's rule editor saves a rule that never had the key
    rules = rules_by_name()

    for name in ("trigger-disp_ni_k_cycle_evaluator", "trigger-disp_ni_k_cycle_evaluator_on_cgslc",
                 "trigger-SCIFLO_L3_DISP_NI"):
        assert rules[name].get("enable_dedup") is True

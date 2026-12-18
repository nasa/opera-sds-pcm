"""The DISP-NI Jenkins form remembers the last run.

Each setting defaults to what the previous build of the job used, so a venue's values are typed once and pre-filled
from then on without being written into the Jenkinsfile. A destroy and a bucket purge are never pre-selected, so
ACTION, COUNTER and PURGE_BUCKETS keep fixed defaults. These read the Jenkinsfile's text; Jenkins itself checks that
it parses (pipeline-model-converter/validate), and only a build shows the defaults carrying over.
"""

import re
from pathlib import Path

import pytest

JENKINSFILE = (Path(__file__).parents[3] / "cluster_provisioning" / "dev-e2e-pge-DISP_NI" / "Jenkinsfile").read_text()
PARAMETERS = JENKINSFILE[JENKINSFILE.index("    parameters {"):JENKINSFILE.index("    environment {")]
DEFINITIONS = re.findall(r"^\s+(string|booleanParam|choice)\(name: '([A-Z_]+)', (.*)$", PARAMETERS, re.M)
NEVER_REMEMBERED = {"ACTION", "COUNTER", "PURGE_BUCKETS"}


def test_the_helpers_are_defined_once_before_the_pipeline():
    for helper in ("def lastOr(", "def lastOrBool(", "def lastFirst("):
        assert JENKINSFILE.count(helper) == 1
        assert JENKINSFILE.index(helper) < JENKINSFILE.index("pipeline {")


@pytest.mark.parametrize("kind, name, rest", [d for d in DEFINITIONS if d[1] not in NEVER_REMEMBERED],
                         ids=[d[1] for d in DEFINITIONS if d[1] not in NEVER_REMEMBERED])
def test_every_other_setting_remembers_its_own_last_value(kind, name, rest):
    helper = {"string": "lastOr", "booleanParam": "lastOrBool", "choice": "lastFirst"}[kind]
    # The helper is given the setting's own name, so a copied line cannot read another setting's value
    assert f"{helper}('{name}'," in rest


@pytest.mark.parametrize("name", sorted(NEVER_REMEMBERED))
def test_a_destroy_or_a_purge_is_never_pre_selected(name):
    (rest,) = [rest for _, n, rest in DEFINITIONS if n == name]

    assert "last" not in rest
    if name == "ACTION":
        assert "choices: ['apply', 'destroy']" in rest
    elif name == "PURGE_BUCKETS":
        assert "defaultValue: false" in rest
    else:
        assert "defaultValue: ''" in rest


@pytest.mark.parametrize("name, fallback", [
    ("AWS_KEYPAIR_NAME", "'pcmdev'"), ("PCM_BRANCH", "'develop'"), ("VENUE", "''"), ("JENKINS_API_USER", "''"),
    ("DISP_NI_SMOKE_K", "'5'"), ("DISP_NI_SMOKE_M", "'3'"), ("DISP_NI_SMOKE_K_SETS", "'5'"),
    ("DISP_NI_SMOKE_PGE_SIM_MODE", "false"),
])
def test_a_setting_without_a_last_value_keeps_its_old_default(name, fallback):
    (rest,) = [rest for _, n, rest in DEFINITIONS if n == name]

    assert f"('{name}', {fallback})" in rest


def test_no_personal_values_are_written_into_the_jenkinsfile():
    for value in ("mcayanan", "83d37d82", "66dec01e"):
        assert value not in JENKINSFILE

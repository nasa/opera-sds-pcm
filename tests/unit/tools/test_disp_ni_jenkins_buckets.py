"""The DISP-NI Jenkins job can use either bucket naming a venue has.

The DISP-S1 pipelines' venues have opera-dev-<type>-fwd-<venue> buckets, which is also what the Terraform module uses
when it is given no names. A venue set up for manual runs can have only opera-dev-<type>-<venue> buckets. The
BUCKET_NAMES choice picks one, and the cluster and the purge step must then use the same six buckets.
"""

import re
from pathlib import Path

REPO = Path(__file__).parents[3]
SMOKE = REPO / "cluster_provisioning" / "dev-e2e-pge-DISP_NI"
JENKINSFILE = (SMOKE / "Jenkinsfile").read_text()
TYPES = ("rs", "cc", "triage", "lts", "isl", "osl")
TFVARS_NAME = {"rs": "dataset_bucket", "cc": "code_bucket", "triage": "triage_bucket", "lts": "lts_bucket",
               "isl": "isl_bucket", "osl": "osl_bucket"}


def test_the_form_offers_both_namings_with_the_fwd_one_first():
    assert ("choice(name: 'BUCKET_NAMES', choices: lastFirst('BUCKET_NAMES', "
            "['opera-dev-<type>-fwd-<VENUE>', 'opera-dev-<type>-<VENUE>'])") in JENKINSFILE


def test_the_suffix_is_never_empty_and_an_unset_choice_means_fwd():
    # Jenkins turns an empty environment value into "null" inside a string, so the suffix always holds the venue
    assert 'env.BUCKET_SUFFIX = plainBucketNames ? "${params.VENUE}" : "fwd-${params.VENUE}"' in JENKINSFILE
    assert "(params.BUCKET_NAMES ?: 'opera-dev-<type>-fwd-<VENUE>')" in JENKINSFILE


def test_terraform_is_given_all_six_bucket_names():
    for bucket_type, variable in TFVARS_NAME.items():
        assert f'{variable} = "opera-dev-{bucket_type}-${{env.BUCKET_SUFFIX}}"' in JENKINSFILE


def test_the_six_variables_reach_the_terraform_module():
    main_tf = (SMOKE / "main.tf").read_text()
    variables_tf = (SMOKE / "variables.tf").read_text()
    for variable in TFVARS_NAME.values():
        assert f'variable "{variable}"' in variables_tf
        assert re.search(rf"\b{variable}\s+= var\.{variable}\b", main_tf)


def test_the_purge_empties_the_same_six_buckets_and_names_none_itself():
    purge = JENKINSFILE[JENKINSFILE.index("stage('Purge Buckets')"):JENKINSFILE.index("stage('Terraform Apply')")]

    assert '["rs", "lts", "triage", "cc", "isl", "osl"]' in purge
    assert '"opera-dev-${type}-${env.BUCKET_SUFFIX}"' in purge
    assert "-fwd-${venue}" not in JENKINSFILE
    assert set(TYPES) == {"rs", "lts", "triage", "cc", "isl", "osl"}


def test_the_suffix_is_set_before_any_stage_uses_it():
    set_at = JENKINSFILE.index("env.BUCKET_SUFFIX =")
    assert set_at < JENKINSFILE.index("stage('Generate Terraform Files')") < JENKINSFILE.index("stage('Purge Buckets')")
    assert JENKINSFILE.index("stage('Resolve Parameters')") < set_at

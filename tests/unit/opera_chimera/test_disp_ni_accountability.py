"""A forward DISP-NI job's inputs are accounted for from the state config that triggered it.

run_sciflo.py builds the accountability object when the job starts, so an input type it does not know fails the job
before the PGE runs. The forward job's dataset type is the state config's, not L2_GSLC_NI as in historical jobs.
"""

import pytest

# opera_chimera needs chimera, which ships on the cluster images but not in every local environment
try:
    from opera_chimera.accountability import OperaAccountability
except ImportError as e:
    pytest.skip(f"accountability is not importable here: {e}", allow_module_level=True)

GSLCS = ["s3://asf/NISAR_L2_PR_GSLC_004_151_A_011_4005_DHDH_A_20260107T155041_20260107T155058_P05023_N_F_J_001.h5",
         "s3://asf/NISAR_L2_PR_GSLC_005_151_A_011_4005_DHDH_A_20260119T155041_20260119T155058_P05023_N_F_J_001.h5"]
COMPRESSED = ["s3://lts/products/GSLC_COMPRESSED/c/OPERA_L2_COMPRESSED-GSLC-NI_4005_26410_DH_c.h5"]
GUNWS = ["s3://asf/NISAR_L2_PR_GUNW_004_151_A_011_005_4000_SH.h5"]


def accountability(dataset_type, metadata):
    context = {"dataset_type": dataset_type, "input_dataset_id": "input-id", "wf_name": "L3_DISP_NI",
               "product_metadata": {"metadata": metadata}}
    return OperaAccountability(context, "/tmp/work")


def test_a_forward_state_config_accounts_for_every_gslc_compressed_gslc_and_gunw():
    result = accountability("disp_ni-kcycle-state-config", {"product_paths": {
        "L2_GSLC_NI": GSLCS, "L2_GSLC_COMPRESSED": COMPRESSED, "L2_GUNW_NI": GUNWS}})

    assert result.input_files_type == "disp_ni-kcycle-state-config"
    assert result.product_paths == GSLCS + COMPRESSED + GUNWS
    assert result.inputs == [path.rsplit("/", 1)[-1] for path in GSLCS + COMPRESSED + GUNWS]


def test_a_state_config_with_no_compressed_gslc_or_gunw_accounts_for_its_gslcs():
    result = accountability("disp_ni-kcycle-state-config", {"product_paths": {"L2_GSLC_NI": GSLCS}})

    assert result.product_paths == GSLCS


def test_a_historical_job_still_accounts_for_its_input_as_before():
    assert accountability("L2_GSLC_NI", {"product_paths": {"L2_GSLC_NI": GSLCS}}).product_paths == []


def test_an_input_type_it_does_not_know_fails_the_job():
    with pytest.raises(RuntimeError, match="Unknown input file type"):
        accountability("disp_ni-unknown-state-config", {})

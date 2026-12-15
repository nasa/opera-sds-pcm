"""The forward stage's checker compares a frame's state configs and its jobs' inputs with the smoke test's plan.

Its verdicts are what check_pcm.py asserts on, so a check that passes whatever GRQ holds would hide a broken
forward chain. These feed it state configs and catalogs that match the plan, and ones that do not.
"""

import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

CHECKER = Path(__file__).parents[3] / "conf" / "sds" / "files" / "test" / "check_disp_ni_forward.py"


@pytest.fixture(scope="module")
def checker():
    spec = importlib.util.spec_from_file_location("check_disp_ni_forward", CHECKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def report(checker, tmp_path):
    return checker.Report(str(tmp_path / "result.txt"))


WINDOW = ["20260311", "20260323", "20260404", "20260416", "20260428"]


def planned(**overrides):
    expected = {"fires": True, "save": False, "superseded": None, "db_excluded": False, "dates_complete": 5,
                "is_complete": True, "window": WINDOW, "n_compressed": 2,
                "compressed_last_dates": ["20260311", "20260404"], "n_gslc_in": 4}
    expected.update(overrides)
    return expected


def state_config(**overrides):
    meta = {"is_complete": True, "compressed_gslc_final": True, "window_sensing_dates": WINDOW, "dates_complete": 5,
            "save_compressed_slc": False, "db_excluded": False, "compressed_gslc_ids": ["a", "b"],
            "completeness_reason": "ready"}
    meta.update(overrides)
    return meta


def errors(report):
    return [line for line in report.lines if line.startswith("ERROR")]


def test_a_state_config_that_is_as_planned_passes(checker, report):
    checker.check_state_config(report, "20260428", state_config(), planned())

    assert errors(report) == []
    assert report.lines and all(line.startswith("SUCCESS") for line in report.lines)


def test_a_missing_state_config_is_an_error(checker, report):
    checker.check_state_config(report, "20260428", None, planned())

    assert errors(report) == ["ERROR: 20260428: no state config"]


@pytest.mark.parametrize("meta, expected, fragment", [
    ({"is_complete": False}, {}, "expected the state config to fire"),
    ({"compressed_gslc_final": False}, {}, "expected the state config to fire"),
    ({"superseded_by": "historical_processing"}, {}, "expected the state config to fire"),
    ({}, {"fires": False}, "expected the state config to stay incomplete"),
    ({"is_complete": False}, {"fires": False, "superseded": "historical_processing"}, "to be superseded by"),
    ({"window_sensing_dates": WINDOW[1:]}, {}, "is not the planned"),
    ({"dates_complete": 4}, {}, "expected 5"),
    ({"save_compressed_slc": True}, {}, "save_compressed_slc is True, expected False"),
    ({"db_excluded": True}, {}, "db_excluded is True, expected False"),
    ({"compressed_gslc_ids": ["a"]}, {}, "uses 1 compressed GSLCs, expected 2"),
], ids=["incomplete", "not-final", "superseded", "fires-when-it-should-not", "wrong-supersession", "window",
        "dates-complete", "save", "excluded", "compressed-count"])
def test_a_state_config_that_differs_from_the_plan_is_an_error(checker, report, meta, expected, fragment):
    checker.check_state_config(report, "20260428", state_config(**meta), planned(**expected))

    assert any(fragment in line for line in errors(report)), report.lines


def test_the_compressed_gslc_count_is_not_checked_for_a_date_whose_window_is_not_complete(checker, report):
    checker.check_state_config(report, "20260428", state_config(is_complete=False, compressed_gslc_ids=[],
                                                                dates_complete=3, window_sensing_dates=WINDOW[:3]),
                               planned(fires=False, is_complete=False, dates_complete=3, window=WINDOW[:3]))

    assert errors(report) == []


def catalog(gslc_dates, compressed=2, gunws=0):
    return {"Input_Files": [f"NISAR_L2_PR_GSLC_004_151_A_011_4005_DHDH_A_{d}T155041_{d}T155058_P05023_N_F_J_001.h5"
                            for d in gslc_dates] +
                           [f"OPERA_L2_COMPRESSED-GSLC-NI_4005_26410_DH_2026{i:02d}01T000000Z_20251108T000000Z_"
                            f"2026{i:02d}01T000000Z_20261028T153405Z_v1.0.h5" for i in range(1, compressed + 1)],
            "Ancillary_Files": [f"NISAR_L2_PR_GUNW_00{i}_151_A_011_00{i + 1}_4000_SH.h5" for i in range(gunws)]
                               + ["algorithm_parameters.yaml", "dem.vrt"]}


def test_a_job_given_the_planned_inputs_passes(checker, report):
    checker.check_job_inputs(report, "20260428", catalog(["20260323", "20260416", "20260428", "20260507"], gunws=3),
                             planned())

    assert errors(report) == []


def test_a_job_given_no_gunws_passes(checker, report):
    checker.check_job_inputs(report, "20260428", catalog(["20260323", "20260416", "20260428", "20260507"]), planned())

    assert errors(report) == []


@pytest.mark.parametrize("args, fragment", [
    (dict(gslc_dates=["20260323", "20260416", "20260428"]), "given 3 GSLCs, expected 4"),
    (dict(gslc_dates=["20260323", "20260416", "20260428", "20260507"], compressed=1), "given 1 compressed GSLCs"),
    (dict(gslc_dates=["20260323", "20260404", "20260428", "20260507"]), "overlapping GSLC"),
    (dict(gslc_dates=["20260323", "20260416", "20260428", "20260507"], gunws=2), "got 2 GUNWs for 4 GSLCs"),
], ids=["gslc-count", "compressed-count", "overlap-not-dropped", "wrong-gunw-count"])
def test_a_job_given_other_inputs_than_planned_is_an_error(checker, report, args, fragment):
    checker.check_job_inputs(report, "20260428", catalog(**args), planned())

    assert any(fragment in line for line in errors(report)), report.lines


def test_the_run_is_waited_on_until_every_state_config_is_where_the_plan_ends_up(checker):
    fired, waiting = state_config(), state_config(is_complete=False)

    assert checker.state_config_as_planned(fired, planned())
    assert not checker.state_config_as_planned(waiting, planned())
    assert checker.state_config_as_planned(waiting, planned(fires=False))
    assert not checker.state_config_as_planned(None, planned())
    assert checker.state_config_as_planned(state_config(superseded_by="historical_processing"),
                                           planned(fires=False, superseded="historical_processing"))


def test_a_product_is_found_by_the_date_its_secondary_pass_is_on(checker):
    eu = MagicMock()
    eu.query.return_value = [
        {"_id": "OPERA_L3_DISP-NI_4005_26410_DH_20251108T155041Z_20251120T155041Z_v0.1_20261208T163148Z"},
        {"_id": "OPERA_L3_DISP-NI_4005_26410_DH_20251226T155043Z_20260119T155044Z_v0.1_20261208T163148Z"}]

    assert checker.find_product(eu, 26410, "20260119")["_id"].startswith("OPERA_L3_DISP-NI_4005_26410_DH_20251226")
    assert checker.find_product(eu, 26410, "20260101") is None


# As GRQ and S3 have it: the metadata's product_s3_paths carry a year/month/day folder (product2dataset) that the
# files are not in, and the catalog.json is not among them; the dataset's s3 url names the real folder
BUCKET = "opera-dev-rs-mcayanan"
PRODUCT = {"_source": {
    "urls": [f"http://{BUCKET}.s3-website-us-west-2.amazonaws.com/products/DISP_NI/26410/id",
             f"s3://s3-us-west-2.amazonaws.com:80/{BUCKET}/products/DISP_NI/26410/id"],
    "metadata": {"product_s3_paths": [f"s3://{BUCKET}/products/DISP_NI/2025/12/26/id/id.nc"]}}}


def test_the_product_folder_is_the_one_in_the_datasets_s3_url_not_the_metadatas_date_folder(checker):
    assert checker.product_folder(PRODUCT) == (BUCKET, "products/DISP_NI/26410/id/")
    assert checker.product_folder({"_source": {"urls": ["http://x/y"]}}) is None


def test_the_catalog_is_read_from_the_folder_the_product_was_published_to(checker):
    s3 = MagicMock()
    s3.list_objects_v2.return_value = {"Contents": [{"Key": "products/DISP_NI/26410/id/id.nc"},
                                                    {"Key": "products/DISP_NI/26410/id/aux.catalog.json"}]}
    s3.get_object.return_value = {"Body": MagicMock(read=lambda: json.dumps({"Input_Files": ["x"]}).encode())}

    assert checker.fetch_catalog(s3, PRODUCT) == {"Input_Files": ["x"]}
    s3.list_objects_v2.assert_called_once_with(Bucket=BUCKET, Prefix="products/DISP_NI/26410/id/")
    s3.get_object.assert_called_once_with(Bucket=BUCKET, Key="products/DISP_NI/26410/id/aux.catalog.json")


def test_a_product_without_a_catalog_json_has_no_catalog(checker):
    s3 = MagicMock()
    s3.list_objects_v2.return_value = {"Contents": [{"Key": "products/DISP_NI/26410/id/id.nc"}]}

    assert checker.fetch_catalog(s3, PRODUCT) is None
    assert checker.fetch_catalog(s3, {"_source": {"urls": []}}) is None


def test_the_frames_products_are_listed_by_secondary_date_for_the_wait(checker):
    eu = MagicMock()
    eu.query.return_value = [
        {"_id": "OPERA_L3_DISP-NI_4005_26410_DH_20251226T155043Z_20260119T155044Z_v0.1_20261208T163148Z"},
        {"_id": "OPERA_L3_DISP-NI_4005_26410_DH_20251226T155043Z_20260131T155045Z_v0.1_20261208T163148Z"}]

    assert sorted(checker.published_products(eu, 26410)) == ["20260119", "20260131"]

"""DISP-NI frame database loading and NISAR GSLC naming.

The frame database drives DISP-NI historical processing, and every GSLC the query finds is keyed
by fields parsed from its granule id. A pattern that does not match real NISAR names (the old
L2_GSLC_NI pattern expected an "F" before the frame number) would leave nothing to process.
"""

import json
import re
from datetime import datetime
from pathlib import Path

import pytest

from data_subscriber.cslc_utils import split_download_batch_id
from data_subscriber.gslc.gslc_utils import (DEFAULT_GSLC_COLLECTION, CbdbDatePhase, CompressedGslcDates, NisarFrame,
                                             build_gslc_cmr_attributes, cbdb_date_phase, disp_ni_cbdb_exclusion_enabled,
                                             disp_ni_frame_id_of, disp_ni_processing_mode_enabled,
                                             drop_gslcs_overlapping_compressed, gslc_collection,
                                             gslc_download_batch_id, gslc_unique_id, nisar_frame_of,
                                             parse_compressed_gslc_dates,
                                             parse_gslc_granule_id, process_disp_ni_frame_db)
from util.conf_util import SettingsConf

TEST_DATA = Path(__file__).parent / "test_data"
DISP_NI_DB = str(TEST_DATA / "opera-nisar-disp-consistent-gslc.json")

# The GSLC sample named in the DISP-NI ICS
ICS_SAMPLE_GSLC = "NISAR_L2_PR_GSLC_004_151_A_011_4005_DHDH_A_20251108T155041_20251108T155058_X05009_N_P_J_001"


def test_frame_database_gives_each_frame_its_nisar_frame_mode_coverage_and_sorted_dates():
    frame_db = process_disp_ni_frame_db(DISP_NI_DB)

    frame = frame_db[26410]
    assert frame.frame_number == 26410
    assert frame.nisar_frames == {"151_?_011"}
    assert (frame.mode, frame.coverage) == ("4005", "P")
    assert frame.sensing_datetimes[0] == datetime(2025, 11, 8, 15, 50, 41)
    assert frame.sensing_datetimes == sorted(frame.sensing_datetimes)
    assert len(frame.sensing_datetimes) == 26
    assert len(frame_db) == 1105

    assert frame_db[12573].nisar_frames == {"072_?_078"}
    assert (frame_db[61].mode, frame_db[61].coverage) == ("2005", "P")


@pytest.mark.parametrize("frame_id, nisar_frame", [(26410, "151_?_011"), (0, "001_?_001"), (175, "001_?_176"),
                                                   (176, "002_?_001")])
def test_a_disp_ni_frame_is_one_nisar_track_and_frame(frame_id, nisar_frame):
    assert nisar_frame_of(frame_id) == nisar_frame


def test_a_frame_covers_its_nisar_frame_in_either_pass_direction():
    frame = NisarFrame(frame_number=26410, nisar_frames={nisar_frame_of(26410)})

    assert frame.covers("151_A_011")
    assert frame.covers("151_D_011")
    assert not frame.covers("151_A_012")


def test_frame_database_sorts_dates_listed_out_of_order(tmp_path):
    db_file = tmp_path / "db.json"
    db_file.write_text(json.dumps({"data": {"5": {"common_mode": "4005", "common_coverage": "F", "sensing_time_list": [
        "2026-01-07T15:50:44", "2025-11-08T15:50:41", "2025-12-02T15:50:42"]}}}))

    frame = process_disp_ni_frame_db(str(db_file))[5]

    assert frame.sensing_datetimes == [datetime(2025, 11, 8, 15, 50, 41), datetime(2025, 12, 2, 15, 50, 42),
                                       datetime(2026, 1, 7, 15, 50, 44)]


@pytest.mark.parametrize("granule_id", [ICS_SAMPLE_GSLC, ICS_SAMPLE_GSLC + ".h5"], ids=["granule_id", "filename"])
def test_granule_id_parses_into_cycle_nisar_frame_mode_and_sensing_start(granule_id):
    gslc = parse_gslc_granule_id(granule_id)

    assert gslc.cycle == 4
    assert gslc.track == 151
    assert gslc.direction == "A"
    assert gslc.nisar_frame == "151_A_011"
    assert gslc.mode == "4005"
    assert gslc.polarization == "DHDH"
    assert gslc.mode_polarization == "4005_DHDH"
    assert gslc.sensing_start == datetime(2025, 11, 8, 15, 50, 41)
    assert gslc.coverage == "P"


def test_granule_ids_in_quad_and_single_pol_modes_parse_too():
    """The North America survey has 2005_QPDH and 0005_NADV granules, so the query must not choke on them."""
    assert parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("4005_DHDH", "2005_QPDH")).polarization == "QPDH"
    assert parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("4005_DHDH", "0005_NADV")).mode_polarization == "0005_NADV"


def test_a_granule_id_that_is_not_a_gslc_is_rejected():
    with pytest.raises(ValueError):
        parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("_GSLC_", "_GCOV_"))


def test_settings_pattern_matches_the_ics_sample_filename():
    """Regression: the frame group used to be F\\d{3}, which no real NISAR filename matches."""
    pattern = SettingsConf().cfg["PRODUCT_TYPES"]["L2_GSLC_NI"]["Pattern"]
    pattern = re.compile(pattern) if isinstance(pattern, str) else pattern

    match = pattern.match(ICS_SAMPLE_GSLC + ".h5")

    assert match is not None
    assert match.group("nisar_frame") == "011"


@pytest.mark.parametrize("mode, coverage, expected", [
    ("4005", "P", ["int,FREQUENCY_A_RANGE_BANDWIDTH,40", "int,FREQUENCY_B_RANGE_BANDWIDTH,5",
                   "string,FULL_FRAME,FALSE"]),
    ("2005", "F", ["int,FREQUENCY_A_RANGE_BANDWIDTH,20", "int,FREQUENCY_B_RANGE_BANDWIDTH,5",
                   "string,FULL_FRAME,TRUE"]),
], ids=["4005_partial", "2005_full"])
def test_cmr_attributes_select_the_frames_gslcs_in_its_mode_and_coverage(mode, coverage, expected):
    frame = NisarFrame(frame_number=26410, nisar_frames={nisar_frame_of(26410)}, mode=mode, coverage=coverage)

    attributes = build_gslc_cmr_attributes(frame)

    assert {"int,TRACK_NUMBER,151", "int,FRAME_NUMBER,11", "string,PRODUCTION_PIPELINE,PR"} <= set(attributes)
    assert set(expected) <= set(attributes)


def test_batch_ids_split_like_disp_s1_batch_ids():
    batch_id = gslc_download_batch_id(26410, 4)

    assert batch_id == "f26410_a4"
    assert split_download_batch_id(batch_id) == (26410, 4)
    assert gslc_unique_id(batch_id, "151_A_011") == "f26410_a4_151_A_011"


# ---------------------------------------------------------------------------------------------------------------
# Forward processing: the CBDB's dates counted into groups, the overlap with a compressed GSLC, the on/off switches
# ---------------------------------------------------------------------------------------------------------------

def frame_with(n_dates):
    return NisarFrame(frame_number=26410, nisar_frames={"151_?_011"}, mode="4005", coverage="F",
                      sensing_datetimes=[datetime(2026, 1, 1) for _ in range(n_dates)])


@pytest.mark.parametrize("n_dates, k, expected", [
    # 12 dates at k=5: two whole groups, then two leftover dates
    (12, 5, ["historical"] * 10 + ["forward"] * 2),
    # exactly whole groups: nothing left over
    (10, 5, ["historical"] * 10),
    # fewer than k: no whole group at all, so every date is no_run
    (4, 5, ["no_run"] * 4),
    (1, 5, ["no_run"]),
    # k - 1 over one group
    (9, 5, ["historical"] * 5 + ["forward"] * 4),
])
def test_cbdb_dates_are_counted_k_at_a_time_from_the_first_date(n_dates, k, expected):
    frame = frame_with(n_dates)

    assert [str(cbdb_date_phase(frame, position, k)) for position in range(n_dates)] == expected


def test_frame_26410_of_adts_cbdb_has_one_whole_group_at_k_15():
    # 26 dates: 15 historical, then 11 left over. No frame of the CBDB has two whole groups
    frame = process_disp_ni_frame_db(DISP_NI_DB)[26410]

    assert len(frame.sensing_datetimes) == 26
    phases = [cbdb_date_phase(frame, position, 15) for position in range(26)]
    assert phases.count(CbdbDatePhase.HISTORICAL) == 15 and phases.count(CbdbDatePhase.FORWARD) == 11


@pytest.mark.parametrize("track, frame_number, expected", [(151, 11, 26410), (1, 1, 0), (47, 14, 8109)])
def test_a_nisar_track_and_frame_number_give_the_disp_ni_frame(track, frame_number, expected):
    assert disp_ni_frame_id_of(track, frame_number) == expected
    assert nisar_frame_of(expected).split("_")[0] == f"{track:03d}"


def test_a_granule_id_gives_its_disp_ni_frame_and_crid():
    gslc = parse_gslc_granule_id(ICS_SAMPLE_GSLC)

    assert disp_ni_frame_id_of(gslc.track, gslc.frame_number) == 26410
    assert gslc.crid == "X05009"


COMPRESSED = ("OPERA_L2_COMPRESSED-GSLC-NI_4005_26410_DH_20260419T000000Z_20251108T000000Z_20260419T000000Z_"
              "20261028T153405Z_v1.0")


def test_a_compressed_gslcs_dates_are_in_its_name():
    assert parse_compressed_gslc_dates(f"{COMPRESSED}.h5") == CompressedGslcDates("20260419", "20251108", "20260419")
    assert parse_compressed_gslc_dates("NISAR_L2_PR_GSLC_004_151_A_011.h5") is None


def gslc_path(day):
    return f"s3://asf/NISAR_L2_PR_GSLC_004_151_A_011_4005_DHDH_A_{day}T155041_{day}T155058_P05023_N_F_J_001.h5"


def test_the_gslc_dated_on_a_compressed_gslcs_last_date_is_dropped():
    paths = [gslc_path(day) for day in ("20260407", "20260419", "20260501")]

    kept = drop_gslcs_overlapping_compressed(paths, [f"s3://lts/{COMPRESSED}/{COMPRESSED}.h5"])

    assert kept == [paths[0], paths[2]]


def test_nothing_is_dropped_without_a_compressed_gslc():
    paths = [gslc_path("20260407"), gslc_path("20260419")]

    assert drop_gslcs_overlapping_compressed(paths, []) == paths


def test_a_path_that_is_not_a_gslc_is_kept_rather_than_silently_dropped():
    paths = ["s3://asf/not-a-gslc.h5", gslc_path("20260419")]

    assert drop_gslcs_overlapping_compressed(paths, [f"{COMPRESSED}.h5"]) == ["s3://asf/not-a-gslc.h5"]


@pytest.mark.parametrize("helper, field", [
    (disp_ni_processing_mode_enabled, "DISP_NI_PROCESSING_MODE_ENABLED"),
    (disp_ni_cbdb_exclusion_enabled, "DISP_NI_CBDB_EXCLUSION_ENABLED"),
])
def test_the_forward_switches_are_on_in_settings_and_read_by_name(tmp_path, helper, field):
    assert SettingsConf().cfg[field] is True
    assert helper() is True

    off = tmp_path / "settings.yaml"
    off.write_text(f"{field}: false\n")
    assert helper(str(off)) is False

    absent = tmp_path / "absent.yaml"
    absent.write_text("OTHER: 1\n")
    assert helper(str(absent)) is True


def test_an_unreadable_switch_counts_as_off(tmp_path):
    assert disp_ni_processing_mode_enabled(str(tmp_path / "missing.yaml")) is False


# ---------------------------------------------------------------------------------------------------------------
# The GSLC collection DISP-NI queries
# ---------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("settings, expected", [
    ({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_PROVISIONAL_V1"}}, "NISAR_L2_GSLC_PROVISIONAL_V1"),
    ({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_V1"}}, "NISAR_L2_GSLC_V1"),
], ids=["provisional", "validated"])
def test_the_gslc_collection_is_the_one_settings_yaml_names(settings, expected):
    assert gslc_collection(settings) == expected


@pytest.mark.parametrize("settings", [{}, {"DISP_NI": {}}, {"DISP_NI": None}],
                         ids=["no_disp_ni", "no_key", "empty_block"])
def test_an_unset_gslc_collection_is_the_validated_one(settings):
    # A venue without the setting must not quietly process the less trusted data
    assert gslc_collection(settings) == "NISAR_L2_GSLC_V1"


@pytest.mark.parametrize("name", ["NISAR_L2_GCOV_V1", "NISAR_L2_GUNW_V1", "NISAR_L2_GSLC_BETA_V1", ""],
                         ids=["gcov", "gunw", "typo", "empty"])
def test_a_collection_that_is_not_a_gslc_one_is_refused_instead_of_guessed(name):
    with pytest.raises(ValueError, match="not a NISAR GSLC collection"):
        gslc_collection({"DISP_NI": {"GSLC_COLLECTION": name}})


def test_the_collection_a_job_uses_is_logged_with_where_it_came_from(caplog):
    with caplog.at_level("INFO"):
        gslc_collection({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_PROVISIONAL_V1"}})
        gslc_collection({})

    messages = [record.getMessage() for record in caplog.records if "takes its GSLCs" in record.getMessage()]
    assert messages == [
        "DISP-NI takes its GSLCs from the CMR collection NISAR_L2_GSLC_PROVISIONAL_V1 "
        "(DISP_NI.GSLC_COLLECTION in settings.yaml)",
        "DISP-NI takes its GSLCs from the CMR collection NISAR_L2_GSLC_V1 "
        "(the default, as DISP_NI.GSLC_COLLECTION is not set)"]


def test_the_shipped_settings_use_the_validated_collection():
    # DISP-NI processes validated GSLCs and never mixes them with provisional ones. Only the smoke test uses
    # provisional, and it sets that itself for its run (see the run_smoke_test.sh tests below).
    settings = SettingsConf(str(Path(__file__).parents[3] / "conf" / "settings.yaml")).cfg

    assert settings["DISP_NI"]["GSLC_COLLECTION"] == "NISAR_L2_GSLC_V1"
    assert gslc_collection(settings) == "NISAR_L2_GSLC_V1"


def test_the_default_gslc_collection_is_the_validated_one_the_walker_and_the_job_spec_share():
    # The walker's fallback, gslc_collection()'s fallback and the hysds-io default must be one and the same name
    import json

    hysds_io = json.loads((Path(__file__).parents[3] / "docker" / "hysds-io.json.gslc_query_hist").read_text())
    (param,) = [p for p in hysds_io["params"] if p["name"] == "gslc_collection"]

    assert DEFAULT_GSLC_COLLECTION == "NISAR_L2_GSLC_V1" == gslc_collection({})
    assert param["default"] == f"--collection-shortname={DEFAULT_GSLC_COLLECTION}"

import logging
from datetime import datetime, timedelta, UTC
from unittest.mock import patch

import pytest

from dist_s1 import submitter_forward
from rtc_utils import determine_acquisition_cycle_for_rtc_granule as aci_of
from util.conf_util import SettingsConf


def _granule_id(agn, satellite, aci):
    """S1C pass of aci 390 on 2026-11-07 (CMR); S1D flies 6 d 13 s after S1C; AGNs 1 h apart"""
    t = datetime(2026, 11, 7, 10, 5, 4, tzinfo=UTC) + timedelta(days=12 * (aci - 390), hours=agn)
    if satellite == "S1D":
        t += timedelta(days=6, seconds=13)
    return f"OPERA_L2_RTC-S1_T156-334240-IW2_{t:%Y%m%dT%H%M%SZ}_{t + timedelta(hours=20):%Y%m%dT%H%M%SZ}_{satellite}_30_v1.0"


def _arrange_tile(mock_dao, sequences):
    """sequences: (agn, satellite) -> acis. The latest-acquired batch is the next to submit."""
    submitter_forward.logger = logging.getLogger(__file__)
    submitter_forward.settings = SettingsConf().cfg
    scs = [
        {"tile_id": "60UXB", "aci": aci, "agn": agn, "satellite": sat, "batch_id": f"60UXB_{agn}_{sat}_{aci}",
         "status": "COMPLETED", "grace_period_expiry": "9999-12-31T23:59:59+00:00", "rtc_granule_ids": [_granule_id(agn, sat, aci)]}
        for (agn, sat), acis in sequences.items() for aci in acis
    ]
    _head_last(scs)
    mock_dao.query_submittable_null_state_configs.return_value = [{"metadata": {"tile_id": "60UXB"}}]
    mock_dao.query_state_configs_by_tile.return_value = [{"metadata": sc} for sc in reversed(scs)]


@patch("dist_s1.submitter_forward.dao")
def test_evaluate_no_gap(mock_dao):
    _arrange_tile(mock_dao, {(agn, sat): [300, 301, 302] for agn in range(4) for sat in ("S1C", "S1D")})

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_gapless"] == ["60UXB"]


@patch("dist_s1.submitter_forward.dao")
def test_evaluate_no_gap_when_an_agn_has_one_satellite_only(mock_dao):
    sequences = {(agn, sat): [300, 301, 302] for agn in range(4) for sat in ("S1C", "S1D")}
    del sequences[(2, "S1D")]
    _arrange_tile(mock_dao, sequences)

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_gapless"] == ["60UXB"]


@patch("dist_s1.submitter_forward.dao")
def test_evaluate_no_gap_across_satellite_handover(mock_dao):
    _arrange_tile(mock_dao, {(3, "S1A"): [377, 378, 379], (3, "S1C"): [380, 381], (0, "S1C"): [380, 381]})

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_gapless"] == ["60UXB"]


@patch("dist_s1.submitter_forward.dao")
def test_evaluate_gap(mock_dao, caplog):
    sequences = {(agn, sat): [300, 301, 302] for agn in range(4) for sat in ("S1C", "S1D")}
    sequences[(2, "S1D")] = [300, 302]
    _arrange_tile(mock_dao, sequences)

    with caplog.at_level(logging.INFO):
        results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_gapped"] == ["60UXB"]
    assert "agn=2 satellite='S1D' pair disjoint" in caplog.text


def _arrange_single_submittable_batch(mock_dao, mock_localize):
    submitter_forward.logger = logging.getLogger(__file__)
    submitter_forward.settings = SettingsConf().cfg

    mock_localize.return_value = (None, None, None, None)

    sc = {
        "tile_id": "60UXB", "aci": 300, "agn": 0, "satellite": "S1A", "batch_id": "60UXB_0_S1A_300", "status": "NULL",
        "grace_period_expiry": "0001-01-01T00:00:00+00:00", "is_usable": True, "is_submittable": True,
        "download_batch_id": "60UXB_0_S1A_300", "current_urls": ["c"], "baseline_urls": ["b"],
        "rtc_granule_ids": [_granule_id(0, "S1A", 300)],
    }
    mock_dao.query_submittable_null_state_configs.return_value = [{"metadata": sc}]
    mock_dao.query_state_configs_by_tile.return_value = [{"metadata": sc}]


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_product_exists_marks_completed_without_submitting(mock_dao, mock_localize, mock_dd, mock_submitter, _):
    _arrange_single_submittable_batch(mock_dao, mock_localize)
    mock_dd.return_value.find_existing_product.return_value = {"_source": {"id": "OPERA_L3_DIST-ALERT-S1_T60UXB_x"}}

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_product_exists"] == ["60UXB"]
    mock_dao.update_state_config_fields.assert_called_once_with("60UXB_0_S1A_300", status="COMPLETED", dist_s1_product_id="OPERA_L3_DIST-ALERT-S1_T60UXB_x")
    mock_submitter.return_value.submit_download_jobs.assert_not_called()


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_active_job_skips_without_submitting(mock_dao, mock_localize, mock_dd, mock_submitter, _):
    _arrange_single_submittable_batch(mock_dao, mock_localize)
    mock_dd.return_value.find_existing_product.return_value = None
    mock_dd.return_value.find_active_job.return_value = {"_source": {"job_id": "job-WF-rtc_for_dist_download-p60UXB_0_S1A_a300"}}

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tiles_job_active"] == ["60UXB"]
    mock_dao.update_state_config_fields.assert_not_called()
    mock_submitter.return_value.submit_download_jobs.assert_not_called()


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_no_product_no_job_submits(mock_dao, mock_localize, mock_dd, mock_submitter, _):
    _arrange_single_submittable_batch(mock_dao, mock_localize)
    mock_dd.return_value.find_existing_product.return_value = None
    mock_dd.return_value.find_active_job.return_value = None
    mock_submitter.return_value.submit_download_jobs.return_value = ["job-123"]

    results = submitter_forward.evaluate(filter_tile_id="60UXB")

    assert results["tile_to_download_job"] == {"60UXB": "job-123"}
    mock_dao.update_state_config_fields.assert_called_once_with("60UXB_0_S1A_300", status="PENDING", download_job_id="job-123")


# CMR: tile 18HWC. AGN 2 (T156) passes about 13.6 h before AGN 3 (T164) on the same day.
# S1D passes of T156 are placed 6 d 13 s after its S1C passes, as measured on T164.
T156_T164 = {
    "18HWC_2_S1C_390": "OPERA_L2_RTC-S1_T156-334240-IW2_20261107T100504Z_20261108T200729Z_S1C_30_v1.0",
    "18HWC_3_S1C_390": "OPERA_L2_RTC-S1_T164-352022-IW2_20261107T234231Z_20261109T025233Z_S1C_30_v1.0",
    "18HWC_2_S1D_390": "OPERA_L2_RTC-S1_T156-334240-IW2_20261113T100517Z_20261114T000000Z_S1D_30_v1.0",
    "18HWC_3_S1D_390": "OPERA_L2_RTC-S1_T164-352022-IW2_20261113T234244Z_20261114T035629Z_S1D_30_v1.0",
    "18HWC_2_S1C_391": "OPERA_L2_RTC-S1_T156-334240-IW2_20261119T100503Z_20261119T150003Z_S1C_30_v1.0",
    "18HWC_3_S1C_391": "OPERA_L2_RTC-S1_T164-352022-IW2_20261119T234231Z_20261120T021552Z_S1C_30_v1.0",
}


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_submits_the_earliest_acquired_batch_across_agns(mock_dao, mock_localize, mock_dd, mock_submitter, _):
    submitter_forward.logger = logging.getLogger(__file__)
    submitter_forward.settings = SettingsConf().cfg
    mock_localize.return_value = (None, None, None, None)
    mock_dd.return_value.find_existing_product.return_value = None
    mock_dd.return_value.find_active_job.return_value = None
    mock_submitter.return_value.submit_download_jobs.return_value = ["job-123"]

    scs = []
    for batch_id, granule_id in T156_T164.items():
        tile_id, agn, satellite, aci = batch_id.split("_")
        scs.append({
            "tile_id": tile_id, "agn": int(agn), "satellite": satellite, "aci": int(aci), "batch_id": batch_id,
            "status": "COMPLETED" if batch_id == "18HWC_2_S1C_390" else "NULL", "rtc_granule_ids": [granule_id],
            "grace_period_expiry": "0001-01-01T00:00:00+00:00", "is_usable": True, "is_submittable": True,
            "download_batch_id": batch_id, "current_urls": ["c"], "baseline_urls": ["b"],
        })
    mock_dao.query_submittable_null_state_configs.return_value = [{"metadata": scs[1]}]
    mock_dao.query_state_configs_by_tile.return_value = [{"metadata": sc} for sc in reversed(scs)]

    submitter_forward.evaluate(filter_tile_id="18HWC")

    mock_dao.update_state_config_fields.assert_called_once_with("18HWC_3_S1C_390", status="PENDING", download_job_id="job-123")


# CMR: burst T164-352022-IW2 (tile 18HWC, AGN 3). S1D flies 6.0 days after S1C; each S1C/S1D pair shares an aci.
T164 = [
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261107T234231Z_20261109T025233Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261113T234244Z_20261114T035629Z_S1D_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261119T234231Z_20261120T021552Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261125T234244Z_20261127T025532Z_S1D_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261201T234230Z_20261202T024620Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20261207T234243Z_20261208T165555Z_S1D_30_v1.0",
]
# CMR: S1A's last passes of T164-352022-IW2 before its 2026-06-30 end date, then S1C continuing.
T164_S1A_END = [
    "OPERA_L2_RTC-S1_T164-352022-IW2_20260603T234323Z_20260604T161331Z_S1A_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20260615T234322Z_20260803T213516Z_S1A_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20260627T234321Z_20260804T051839Z_S1A_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20260710T234228Z_20260717T223825Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T164-352022-IW2_20260722T234228Z_20260723T000000Z_S1C_30_v1.0",
]
S1A_END = {"S1A": datetime(2026, 6, 30, tzinfo=UTC)}


def _state_configs(tile_id, agn, granule_ids):
    """the latest-acquired batch is the next to submit"""
    return _head_last([{
        "tile_id": tile_id, "agn": agn, "satellite": g.split("_")[6], "aci": aci_of(g), "status": "COMPLETED",
        "batch_id": f'{tile_id}_{agn}_{g.split("_")[6]}_{aci_of(g)}', "rtc_granule_ids": [g],
    } for g in granule_ids])


def _head_last(scs):
    max(scs, key=submitter_forward.acquisition_ts)["status"] = "NULL"
    return scs


def _without(scs, satellite, aci):
    return [sc for sc in scs if (sc["satellite"], sc["aci"]) != (satellite, aci)]


def test_is_tile_gapped_when_last_pass_is_missing_and_a_later_pass_arrived(caplog):
    submitter_forward.logger = logging.getLogger(__file__)
    s1c_393 = "OPERA_L2_RTC-S1_T164-352022-IW2_20261213T234230Z_20261214T060505Z_S1C_30_v1.0"
    scs = _without(_state_configs("18HWC", 3, T164 + [s1c_393]), "S1D", 392)

    with caplog.at_level(logging.INFO):
        assert submitter_forward.is_tile_gapped("18HWC", scs, S1A_END, {})
    assert "agn=3 satellite='S1D' next pass overdue" in caplog.text


def test_is_tile_gapped_not_before_the_last_pass_is_due():
    submitter_forward.logger = logging.getLogger(__file__)
    scs = _without(_state_configs("18HWC", 3, T164), "S1D", 392)

    assert not submitter_forward.is_tile_gapped("18HWC", scs, S1A_END, {})


def test_is_tile_gapped_not_after_a_satellite_end_date():
    submitter_forward.logger = logging.getLogger(__file__)

    assert not submitter_forward.is_tile_gapped("18HWC", _state_configs("18HWC", 3, T164_S1A_END), S1A_END, {})


def test_is_tile_gapped_when_a_satellite_without_an_end_date_stops():
    submitter_forward.logger = logging.getLogger(__file__)

    assert submitter_forward.is_tile_gapped("18HWC", _state_configs("18HWC", 3, T164_S1A_END), {}, {})


# CMR: burst T156-334240-IW2 (tile 18HWC, AGN 2). S1D's last pass is 2026-07-28; S1C continues.
T156_S1D_END = [
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260704T100514Z_20261010T085453Z_S1D_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260710T100501Z_20260717T164940Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260716T100514Z_20261010T150751Z_S1D_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260722T100501Z_20260727T062248Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260728T100515Z_20261010T110721Z_S1D_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260803T100502Z_20260803T153942Z_S1C_30_v1.0",
    "OPERA_L2_RTC-S1_T156-334240-IW2_20260815T100503Z_20260815T214957Z_S1C_30_v1.0",
]
S1D_T156_END = {"S1D": [(submitter_forward.parse_burst_range("T156-334236..T156-334243"), datetime(2026, 7, 29, tzinfo=UTC))]}


def test_is_tile_gapped_when_a_satellite_stops_covering_a_burst_range_without_an_end_date(caplog):
    submitter_forward.logger = logging.getLogger(__file__)

    with caplog.at_level(logging.INFO):
        assert submitter_forward.is_tile_gapped("18HWC", _state_configs("18HWC", 2, T156_S1D_END), S1A_END, {})
    assert "agn=2 satellite='S1D' next pass overdue" in caplog.text


def test_is_tile_gapped_not_after_a_burst_range_coverage_end_date():
    submitter_forward.logger = logging.getLogger(__file__)

    assert not submitter_forward.is_tile_gapped("18HWC", _state_configs("18HWC", 2, T156_S1D_END), S1A_END, S1D_T156_END)


def test_is_tile_gapped_when_a_pass_before_the_coverage_end_date_is_missing():
    submitter_forward.logger = logging.getLogger(__file__)
    scs = [sc for sc in _state_configs("18HWC", 2, T156_S1D_END) if "20260728T" not in sc["rtc_granule_ids"][0]]

    assert submitter_forward.is_tile_gapped("18HWC", scs, S1A_END, S1D_T156_END)


def test_is_tile_gapped_when_the_burst_is_outside_the_ended_range():
    submitter_forward.logger = logging.getLogger(__file__)
    other_range = {"S1D": [(submitter_forward.parse_burst_range("T156-334236..T156-334239"), datetime(2026, 7, 29, tzinfo=UTC))]}

    assert submitter_forward.is_tile_gapped("18HWC", _state_configs("18HWC", 2, T156_S1D_END), S1A_END, other_range)


def test_sequence_end_not_until_coverage_ends_for_every_burst_of_the_batch():
    # T156-333174-IW1 is still imaged by S1D after 2026-07-28 (ASF); its granule id here is modelled
    sc = {"rtc_granule_ids": [T156_S1D_END[4], "OPERA_L2_RTC-S1_T156-333174-IW1_20260728T100400Z_20261010T110721Z_S1D_30_v1.0"]}

    assert submitter_forward.sequence_end("S1D", sc, {}, S1D_T156_END) is None
    assert submitter_forward.sequence_end("S1D", {"rtc_granule_ids": [T156_S1D_END[4]]}, {}, S1D_T156_END) == datetime(2026, 7, 29, tzinfo=UTC)


def test_parse_burst_range_rejects_a_range_across_tracks():
    with pytest.raises(ValueError):
        submitter_forward.parse_burst_range("T156-334236..T157-334243")


@patch("dist_s1.submitter_forward.dao")
def test_evaluate_reads_coverage_end_dates_from_settings(mock_dao):
    submitter_forward.logger = logging.getLogger(__file__)
    submitter_forward.settings = SettingsConf().cfg
    scs = _state_configs("18HWC", 2, T156_S1D_END)
    for sc in scs:
        sc.update(grace_period_expiry="9999-12-31T23:59:59+00:00")
    mock_dao.query_submittable_null_state_configs.return_value = [{"metadata": scs[-1]}]
    mock_dao.query_state_configs_by_tile.return_value = [{"metadata": sc} for sc in scs]

    results = submitter_forward.evaluate(filter_tile_id="18HWC")

    assert results["tiles_gapless"] == ["18HWC"]


# CMR: tile 18HWC. AGN 2 = T156 (S1C only since 2026-07-28), AGN 3 = T164 (S1C and S1D).
T156_T164_DEC = {
    "18HWC_2_S1C_391": "OPERA_L2_RTC-S1_T156-334240-IW2_20261119T100503Z_20261119T150003Z_S1C_30_v1.0",
    "18HWC_3_S1C_391": "OPERA_L2_RTC-S1_T164-352022-IW2_20261119T234231Z_20261120T021552Z_S1C_30_v1.0",
    "18HWC_3_S1D_391": "OPERA_L2_RTC-S1_T164-352022-IW2_20261125T234244Z_20261127T025532Z_S1D_30_v1.0",
    "18HWC_2_S1C_392": "OPERA_L2_RTC-S1_T156-334240-IW2_20261201T100503Z_20261201T150410Z_S1C_30_v1.0",
    "18HWC_3_S1C_392": "OPERA_L2_RTC-S1_T164-352022-IW2_20261201T234230Z_20261202T024620Z_S1C_30_v1.0",
    "18HWC_2_S1C_393": "OPERA_L2_RTC-S1_T156-334240-IW2_20261213T100502Z_20261213T150455Z_S1C_30_v1.0",
    "18HWC_3_S1C_393": "OPERA_L2_RTC-S1_T164-352022-IW2_20261213T234230Z_20261214T060505Z_S1C_30_v1.0",
}  # 18HWC_3_S1D_392 (2026-12-07) is missing


def _arrange_18hwc_dec(mock_dao, mock_localize, mock_dd, mock_submitter, completed):
    submitter_forward.logger = logging.getLogger(__file__)
    submitter_forward.settings = SettingsConf().cfg
    mock_localize.return_value = (None, None, None, None)
    mock_dd.return_value.find_existing_product.return_value = None
    mock_dd.return_value.find_active_job.return_value = None
    mock_submitter.return_value.submit_download_jobs.return_value = ["job-123"]

    scs = []
    for batch_id, granule_id in T156_T164_DEC.items():
        tile_id, agn, satellite, aci = batch_id.split("_")
        scs.append({
            "tile_id": tile_id, "agn": int(agn), "satellite": satellite, "aci": int(aci), "batch_id": batch_id,
            "status": "COMPLETED" if batch_id in completed else "NULL", "rtc_granule_ids": [granule_id],
            "grace_period_expiry": "0001-01-01T00:00:00+00:00", "is_usable": True, "is_submittable": True,
            "download_batch_id": batch_id, "current_urls": ["c"], "baseline_urls": ["b"],
        })
    mock_dao.query_submittable_null_state_configs.return_value = [{"metadata": sc} for sc in scs if sc["status"] == "NULL"]
    mock_dao.query_state_configs_by_tile.return_value = [{"metadata": sc} for sc in reversed(scs)]


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_submits_a_batch_acquired_before_a_missing_pass(mock_dao, mock_localize, mock_dd, mock_submitter, _):
    completed = ["18HWC_2_S1C_391", "18HWC_3_S1C_391", "18HWC_3_S1D_391", "18HWC_2_S1C_392"]
    _arrange_18hwc_dec(mock_dao, mock_localize, mock_dd, mock_submitter, completed)

    results = submitter_forward.evaluate(filter_tile_id="18HWC")

    assert "tiles_gapped" not in results
    mock_dao.update_state_config_fields.assert_called_once_with("18HWC_3_S1C_392", status="PENDING", download_job_id="job-123")


@patch("dist_s1.submitter_forward.RTCForDistProductCatalog")
@patch("dist_s1.submitter_forward.DownloadJobSubmitter")
@patch("dist_s1.submitter_forward.DistDependency")
@patch("dist_s1.submitter_forward.localize_dist_burst_db")
@patch("dist_s1.submitter_forward.dao")
def test_evaluate_gapped_once_the_next_batch_follows_a_missing_pass(mock_dao, mock_localize, mock_dd, mock_submitter, _, caplog):
    completed = ["18HWC_2_S1C_391", "18HWC_3_S1C_391", "18HWC_3_S1D_391", "18HWC_2_S1C_392", "18HWC_3_S1C_392"]
    _arrange_18hwc_dec(mock_dao, mock_localize, mock_dd, mock_submitter, completed)

    with caplog.at_level(logging.INFO):
        results = submitter_forward.evaluate(filter_tile_id="18HWC")

    assert results["tiles_gapped"] == ["18HWC"]
    assert "agn=3 satellite='S1D' next pass overdue" in caplog.text
    mock_dao.update_state_config_fields.assert_not_called()

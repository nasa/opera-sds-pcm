"""The DISP-NI k-cycle evaluator turns each new GSLC into a forward state config.

A state config says whether the forward DISP-NI job for a frame and date is ready: the k most recent dates ending
with it are all there, the compressed GSLCs the job uses are published and locked in, and nothing makes it a date
historical processing owns. These tests run the evaluator against an in-memory GRQ, with k=5 and m=3 as the smoke
test does. Frame 26410 has 12 dates in the CBDB: two whole groups (dates 1-10) and two leftover dates (11 and 12).
"""

from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from data_subscriber.gslc import disp_ni_constants as c
from data_subscriber.gslc import disp_ni_k_cycle_evaluator as evaluator_mod
from data_subscriber.gslc import disp_ni_state_config
from data_subscriber.gslc.gslc_utils import NisarFrame

K, M = 5, 3
FRAME = 26410
FIRST_CYCLE = 4
START = datetime(2026, 1, 1, 15, 50, 41)
SHORT_FRAME = 9001
FOOTPRINT = [{"lat": 34.0, "lon": -118.0}, {"lat": 35.0, "lon": -117.0}, {"lat": 34.5, "lon": -116.0}]


def date_n(n: int, start=START) -> datetime:
    """The sensing datetime of the frame's n-th date (1-based), 12 days apart."""
    return start + timedelta(days=12 * (n - 1))


def ymd(n: int) -> str:
    return date_n(n).strftime("%Y%m%d")


def gslc_id(n: int, frame_id=FRAME, polarization="DHDH", counter="001") -> str:
    track, frame = divmod(frame_id, 176)
    start = date_n(n).strftime("%Y%m%dT%H%M%S")
    return (f"NISAR_L2_PR_GSLC_{FIRST_CYCLE + n - 1:03d}_{track + 1:03d}_A_{frame + 1:03d}_4005_{polarization}_A_"
            f"{start}_{start[:-2]}58_P05023_N_F_J_{counter}")


def gslc_path(n: int, frame_id=FRAME, polarization="DHDH") -> str:
    return f"s3://asf/{gslc_id(n, frame_id, polarization)}.h5"


def make_frame(frame_id=FRAME, n_dates=12) -> NisarFrame:
    return NisarFrame(frame_number=frame_id, nisar_frames={"151_?_011"} if frame_id == FRAME else {"152_?_001"},
                      sensing_datetimes=[date_n(n) for n in range(1, n_dates + 1)], mode="4005", coverage="F")


def catalog_hit(n: int, frame_id=FRAME):
    """A historical GSLC in gslc_catalog."""
    return {"_id": f"f{frame_id}_a{FIRST_CYCLE + n - 1}", "_source": {
        "frame_id": frame_id, "granule_id": gslc_id(n, frame_id), "acquisition_ts": date_n(n).strftime("%Y-%m-%dT%H:%M:%S"),
        "acquisition_cycle": FIRST_CYCLE + n - 1, "nisar_frame": "151_A_011", "polarization": "DHDH",
        "mode": "4005", "coverage": "F", "s3_url": gslc_path(n, frame_id), "bounding_box": FOOTPRINT}}


def forward_hit(n: int, frame_id=FRAME, polarization="DHDH", counter="001"):
    """A GSLC gslc_catalog_ingest published as an L2_GSLC_NI."""
    granule_id = gslc_id(n, frame_id, polarization, counter)
    return {"_id": granule_id, "_source": {"dataset": "L2_GSLC_NI", "metadata": {
        c.FRAME_ID: frame_id, c.GSLC_NISAR_FRAME: "151_A_011", c.ACQUISITION_CYCLE: FIRST_CYCLE + n - 1,
        c.SENSING_DATE: ymd(n), c.GSLC_MODE: "4005", c.GSLC_POLARIZATION: polarization, c.GSLC_COVERAGE: "F",
        c.GSLC_PRODUCT_S3_PATHS: [f"s3://asf/{granule_id}.h5"], c.BOUNDING_BOX: FOOTPRINT}}}


def compressed_hit(last_n: int, first_n: int, frame_id=FRAME):
    """The compressed GSLC a job wrote for dates first_n to last_n."""
    name = (f"OPERA_L2_COMPRESSED-GSLC-NI_4005_{frame_id:05d}_DH_{ymd(last_n)}T000000Z_{ymd(first_n)}T000000Z_"
            f"{ymd(last_n)}T000000Z_20261028T153405Z_v1.0")
    return {"_id": name, "_source": {"metadata": {
        "frame_id": frame_id, "last_date_time": date_n(last_n).strftime("%Y-%m-%dT00:00:00.000000Z"),
        "product_s3_paths": [f"s3://lts/products/GSLC_COMPRESSED/{name}/{name}.h5",
                             f"s3://lts/products/GSLC_COMPRESSED/{name}/{name}.iso.xml"]}}}


class FakeEs:
    """In-memory GRQ: answers the evaluator's queries and keeps the state configs it writes."""

    def __init__(self):
        self.forward = []     # L2_GSLC_NI hits
        self.catalog = []     # gslc_catalog hits
        self.compressed = []  # L2_GSLC_COMPRESSED hits
        self.batch_procs = []
        self.configs = {}     # state config id -> metadata
        self.es = MagicMock()

    def search_by_id(self, id=None, index=None, ignore=None):
        if id in self.configs:
            return {"found": True, "_index": "grq_1_disp_ni-kcycle-state-config-2026.12",
                    "_source": {"metadata": self.configs[id]}}
        return {"found": False}

    def query(self, index=None, body=None, **kwargs):
        query = body["query"]
        if index == c.GSLC_INDEX:
            return [h for h in self.forward if h["_source"]["metadata"][c.FRAME_ID] == query["term"]["metadata.frame_id"]]
        if index == c.GSLC_CATALOG_INDEX:
            return [h for h in self.catalog if h["_source"]["frame_id"] == query["term"]["frame_id"]]
        if index == c.COMPRESSED_GSLC_INDEX:
            return [h for h in self.compressed
                    if h["_source"]["metadata"]["frame_id"] == query["term"]["metadata.frame_id"]]
        if index == c.BATCH_PROC_INDEX:
            return [{"_source": proc} for proc in self.batch_procs]
        if index.startswith("grq_*_disp_ni-kcycle-state-config"):
            return self.query_state_configs(query["bool"])
        raise AssertionError(f"unexpected query of {index}: {body}")

    def query_state_configs(self, bool_query):
        wanted = {}
        after = None
        for clause in bool_query["must"]:
            if "range" in clause:
                after = clause["range"]["metadata.sensing_date"]["gt"]
            else:
                ((field, value),) = clause["term"].items()
                wanted[field] = value
        hits = []
        for config_id, meta in self.configs.items():
            if any(meta.get(field.removeprefix("metadata.")) != value
                   for field, value in wanted.items() if field != "dataset_type.keyword"):
                continue
            if after and not meta[c.SENSING_DATE] > after:
                continue
            if meta.get(c.COMPRESSED_GSLC_FINAL) or meta.get(c.SUPERSEDED_BY):
                continue
            hits.append({"_id": config_id, "_source": {"metadata": meta}})
        return hits


@pytest.fixture
def es(monkeypatch):
    fake = FakeEs()

    def fake_create_dataset(dataset_name, metadata, start_time, end_time=None, geojson=None, expiration_time=None,
                            dataset_type=None):
        fake.configs[dataset_name] = metadata

    monkeypatch.setattr(disp_ni_state_config, "create_state_config_dataset", fake_create_dataset)
    monkeypatch.setattr(evaluator_mod, "create_info_message_files", lambda **kwargs: None)
    return fake


def make_evaluator(es, frames=None, k=K, m=M, processing_mode=True, cbdb_exclusion=True):
    frames = frames if frames is not None else {FRAME: make_frame()}
    with patch.object(evaluator_mod, "disp_ni_processing_mode_enabled", return_value=processing_mode), \
            patch.object(evaluator_mod, "disp_ni_cbdb_exclusion_enabled", return_value=cbdb_exclusion):
        return evaluator_mod.DispNiKCycleEvaluator(es, k=k, m=m, frame_db=frames)


def config_id(n, frame_id=FRAME, k=K, m=M):
    return f"disp_ni-kcycle-k{k}-m{m}-f{frame_id}-{ymd(n)}-state-config"


def ingest(es, evaluator, n, frame_id=FRAME, **kwargs):
    """What gslc_catalog_ingest and the trigger rule do for a GSLC: publish it, then run the evaluator on it.

    A real evaluator job reads GRQ afresh, so the evaluator's per-job caches are dropped between GSLCs."""
    for cache in (evaluator._forward_records_cache, evaluator._catalog_records_cache, evaluator._compressed_cache,
                  evaluator._gunw_cache):
        cache.clear()
    hit = forward_hit(n, frame_id, **kwargs)
    es.forward.append(hit)
    metadata = hit["_source"]["metadata"]
    evaluator.evaluate(hit["_id"], metadata, c.GSLC_DATASET_TYPE)
    return es.configs.get(config_id(n, frame_id, evaluator.k, evaluator.m))


def historical_run(es, groups=2):
    """The state of GRQ after the historical walk ran `groups` k-sets of frame 26410: their GSLCs are cataloged
    and each k-set's compressed GSLC is published."""
    for group in range(groups):
        first = group * K + 1
        es.catalog.extend(catalog_hit(n) for n in range(first, first + K))
        es.compressed.append(compressed_hit(first + K - 1, first))


# ---------------------------------------------------------------------------------------------------------------
# A forward date after the historical run
# ---------------------------------------------------------------------------------------------------------------

def test_the_first_leftover_date_gets_the_k_most_recent_dates_and_the_compressed_gslcs_before_it(es):
    historical_run(es)
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    assert meta[c.WINDOW_SENSING_DATES] == [ymd(n) for n in range(7, 12)]
    assert meta[c.IS_COMPLETE] and meta[c.COMPRESSED_GSLC_FINAL]
    assert meta[c.PROCESSING_MODE] == "forward"
    assert meta[c.COMPRESSED_GSLC_PENDING] == []
    # Both groups' compressed GSLCs (m - 1 = 2), the newest's .h5 only
    assert meta[c.COMPRESSED_GSLC_IDS] == sorted([compressed_hit(10, 6)["_id"], compressed_hit(5, 1)["_id"]])
    paths = meta[c.PRODUCT_PATHS]
    assert len(paths[c.COMPRESSED_GSLC_DATASET_TYPE]) == 2
    assert all(path.endswith(".h5") for path in paths[c.COMPRESSED_GSLC_DATASET_TYPE])
    # The window keeps date 10, which group 2's compressed GSLC ends on: the PGE precondition drops it, not this
    assert paths[c.GSLC_DATASET_TYPE] == [gslc_path(n) for n in range(7, 12)]
    assert meta[c.SAVE_COMPRESSED_SLC] is False
    assert (meta[c.FREQUENCY], meta[c.POLARIZATION]) == ("frequencyA", "HH")
    assert meta[c.BOUNDING_BOX] == [-118.0, 34.0, -116.0, 35.0]


def test_the_state_config_is_written_even_when_the_window_is_incomplete(es):
    historical_run(es)
    del es.catalog[-1]      # date 10's GSLC is not cataloged
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    assert not meta[c.IS_COMPLETE] and not meta[c.COMPRESSED_GSLC_FINAL]
    assert meta[c.DATES_COMPLETE] == 4
    assert meta[c.COMPLETENESS_REASON].startswith("K-window incomplete: 4/5 GSLCs found")


def test_the_kth_date_after_the_latest_compressed_gslc_saves_a_new_one(es):
    historical_run(es)
    evaluator = make_evaluator(es)
    saves = {}
    for n in range(11, 16):
        saves[n] = ingest(es, evaluator, n)[c.SAVE_COMPRESSED_SLC]

    assert saves == {11: False, 12: False, 13: False, 14: False, 15: True}


def test_a_state_config_waits_for_the_compressed_gslc_of_an_earlier_group_that_is_not_published_yet(es):
    historical_run(es, groups=1)
    es.catalog.extend(catalog_hit(n) for n in range(6, 11))   # group 2 ran, but its compressed GSLC is not there
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    assert meta[c.IS_COMPLETE]
    assert meta[c.COMPRESSED_GSLC_PENDING] == [ymd(10)]
    assert meta[c.COMPRESSED_GSLC_FINAL] is False
    assert "awaiting compressed GSLCs at" in meta[c.COMPLETENESS_REASON]


def test_a_new_compressed_gslc_unlocks_the_state_configs_waiting_for_it(es):
    historical_run(es, groups=1)
    es.catalog.extend(catalog_hit(n) for n in range(6, 11))
    evaluator = make_evaluator(es)
    ingest(es, evaluator, 11)
    ingest(es, evaluator, 12)
    assert not es.configs[config_id(11)][c.COMPRESSED_GSLC_FINAL]

    es.compressed.append(compressed_hit(10, 6))
    trigger = compressed_hit(10, 6)
    make_evaluator(es).evaluate(trigger["_id"], {c.FRAME_ID: FRAME}, c.COMPRESSED_GSLC_DATASET_TYPE)

    for n in (11, 12):
        meta = es.configs[config_id(n)]
        assert meta[c.COMPRESSED_GSLC_FINAL] and meta[c.IS_COMPLETE]
        assert compressed_hit(10, 6)["_id"] in meta[c.COMPRESSED_GSLC_IDS]


def test_a_final_state_config_is_never_rewritten(es):
    historical_run(es)
    evaluator = make_evaluator(es)
    first = ingest(es, evaluator, 11)
    es.compressed.append(compressed_hit(15, 11))     # a compressed GSLC that would change what date 11 takes

    make_evaluator(es).evaluate(forward_hit(11)["_id"], forward_hit(11)["_source"]["metadata"],
                                c.GSLC_DATASET_TYPE, force_publish=True)

    assert es.configs[config_id(11)] is first


def test_a_date_that_arrives_late_changes_the_windows_of_the_later_state_configs_that_have_not_fired(es):
    # The CBDB lists dates 1-4 of this frame, so new dates need k=5 of them to fire. Dates 6 and 7 arrive before 5.
    frames = {SHORT_FRAME: make_frame(SHORT_FRAME, n_dates=K - 1)}
    evaluator = make_evaluator(es, frames)
    ingest(es, evaluator, 6, frame_id=SHORT_FRAME)
    ingest(es, evaluator, 7, frame_id=SHORT_FRAME)
    assert es.configs[config_id(7, SHORT_FRAME)][c.WINDOW_SENSING_DATES] == [ymd(6), ymd(7)]

    ingest(es, evaluator, 5, frame_id=SHORT_FRAME)

    assert es.configs[config_id(6, SHORT_FRAME)][c.WINDOW_SENSING_DATES] == [ymd(5), ymd(6)]
    assert es.configs[config_id(7, SHORT_FRAME)][c.WINDOW_SENSING_DATES] == [ymd(5), ymd(6), ymd(7)]


def test_a_date_that_arrives_late_does_not_touch_later_state_configs_that_already_fired(es):
    # The CBDB lists dates 1-10, so dates 11, 12 and 13 are all new
    historical_run(es)
    evaluator = make_evaluator(es, {FRAME: make_frame(n_dates=10)})
    ingest(es, evaluator, 11)
    fired = ingest(es, evaluator, 13)       # complete with 12 unknown, so it fired
    assert fired[c.COMPRESSED_GSLC_FINAL]

    ingest(es, evaluator, 12)

    assert es.configs[config_id(13)] is fired


def test_a_date_after_a_leftover_date_that_is_not_ingested_yet_waits_for_it(es):
    # The CBDB lists dates 1-12: 11 and 12 are leftovers the historical script has not handed over yet
    historical_run(es)
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 13)

    assert meta[c.WINDOW_SENSING_DATES] == [ymd(n) for n in range(9, 14)]
    assert not meta[c.IS_COMPLETE] and meta[c.DATES_COMPLETE] == 3     # 9, 10 and 13; 11 and 12 are not there yet


def test_the_leftover_dates_arriving_complete_the_later_date_that_waited_for_them(es):
    historical_run(es)
    evaluator = make_evaluator(es)
    ingest(es, evaluator, 13)

    ingest(es, evaluator, 11)
    ingest(es, evaluator, 12)

    meta = es.configs[config_id(13)]
    assert meta[c.IS_COMPLETE] and meta[c.COMPRESSED_GSLC_FINAL]
    assert [e[c.IS_COMPLETE] for e in meta[c.WINDOW_ENTRIES]] == [True] * 5


def test_a_forward_record_wins_over_the_catalog_for_a_date_in_both(es):
    historical_run(es)
    es.forward.append(forward_hit(10, counter="002"))     # date 10 was ingested again, as a reprocessed granule
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    entry = next(e for e in meta[c.WINDOW_ENTRIES] if e[c.SENSING_DATE] == ymd(10))
    assert entry["source"] == evaluator_mod.SOURCE_FORWARD_RECORD
    assert entry[c.GSLC_GRANULE_ID].endswith("_002")


def test_the_newest_granule_of_a_date_is_the_one_used(es):
    historical_run(es)
    es.forward.append(forward_hit(11, counter="001"))
    es.forward.append(forward_hit(11, counter="003"))
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11, counter="002")

    entry = next(e for e in meta[c.WINDOW_ENTRIES] if e[c.SENSING_DATE] == ymd(11))
    assert entry[c.GSLC_GRANULE_ID].endswith("_003")


def test_a_window_mixing_polarization_channels_is_incomplete(es):
    historical_run(es)
    evaluator = make_evaluator(es)
    ingest(es, evaluator, 11)

    meta = ingest(es, evaluator, 12, polarization="SVSV")

    assert not meta[c.IS_COMPLETE]
    assert "mixed frequencies/polarizations" in meta[c.COMPLETENESS_REASON]


# ---------------------------------------------------------------------------------------------------------------
# Dates the CBDB gives to the historical run, and dates it leaves out
# ---------------------------------------------------------------------------------------------------------------

def test_a_date_of_a_whole_group_is_superseded_by_historical_processing(es):
    historical_run(es)
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 8)

    assert meta[c.SUPERSEDED_BY] == c.SUPERSEDED_BY_HISTORICAL_PROCESSING
    assert meta[c.SAVE_COMPRESSED_SLC] is False
    assert "superseded_by=historical_processing" in meta[c.COMPLETENESS_REASON]


def test_a_superseded_historical_date_warns_when_no_batch_proc_covers_its_group(es):
    historical_run(es)
    evaluator = make_evaluator(es)

    ingest(es, evaluator, 8)

    assert any("NO HISTORICAL BATCH PROC" in msg for msg in evaluator.msgs)


def test_a_superseded_historical_date_does_not_warn_when_a_batch_proc_covers_its_group(es):
    historical_run(es)
    es.batch_procs.append({"job_type": "gslc_query_hist", "frames": [[FRAME, FRAME]],
                           "data_start_date": "2026-01-01T00:00:00", "data_end_date": "2026-12-31T00:00:00"})
    evaluator = make_evaluator(es)

    ingest(es, evaluator, 8)

    assert not any("NO HISTORICAL BATCH PROC" in msg for msg in evaluator.msgs)


def test_a_date_of_a_frame_with_no_whole_group_is_no_run_and_superseded_without_a_warning(es):
    frames = {SHORT_FRAME: make_frame(SHORT_FRAME, n_dates=K - 1)}
    evaluator = make_evaluator(es, frames)

    meta = ingest(es, evaluator, 2, frame_id=SHORT_FRAME)

    assert meta[c.SUPERSEDED_BY] == c.SUPERSEDED_BY_HISTORICAL_PROCESSING
    assert not any("NO HISTORICAL BATCH PROC" in msg for msg in evaluator.msgs)


def test_the_first_runs_of_a_frame_with_no_whole_group_wait_for_k_new_dates_and_need_no_compressed_gslc(es):
    # The CBDB lists dates 1-4, so 5 and later are new. Dates 1-4 are never ingested.
    frames = {SHORT_FRAME: make_frame(SHORT_FRAME, n_dates=K - 1)}
    evaluator = make_evaluator(es, frames)

    results = {n: ingest(es, evaluator, n, frame_id=SHORT_FRAME) for n in range(K, 2 * K)}

    # Dates 5-8 are the first k-1 new dates: their windows hold 1 to 4 dates, so they are incomplete
    for n, expected_dates in zip(range(K, 2 * K - 1), range(1, K)):
        assert results[n][c.DATES_COMPLETE] == expected_dates
        assert not results[n][c.IS_COMPLETE] and not results[n].get(c.SUPERSEDED_BY)
    # Date 9 is the k-th new date: 5 GSLCs, no compressed GSLC, and it saves the frame's first
    first = results[2 * K - 1]
    assert first[c.IS_COMPLETE] and first[c.COMPRESSED_GSLC_FINAL]
    assert first[c.COMPRESSED_GSLC_IDS] == [] and first[c.PRODUCT_PATHS][c.COMPRESSED_GSLC_DATASET_TYPE] == []
    assert first[c.SAVE_COMPRESSED_SLC] is True
    assert first[c.WINDOW_SENSING_DATES] == [ymd(n) for n in range(K, 2 * K)]
    assert "no compressed GSLCs required (early window)" in first[c.COMPLETENESS_REASON]


def test_a_date_already_holding_a_compressed_gslc_is_superseded_by_it(es):
    historical_run(es)
    evaluator = make_evaluator(es)
    for n in range(11, 15):
        ingest(es, evaluator, n)
    es.compressed.append(compressed_hit(15, 11))     # date 15 already ran

    meta = ingest(es, make_evaluator(es), 15)

    assert meta[c.SUPERSEDED_BY] == c.SUPERSEDED_BY_EXISTING_CGSLC
    assert meta[c.SAVE_COMPRESSED_SLC] is False


def test_a_date_the_cbdb_leaves_out_takes_no_window_slot_and_its_own_state_config_stays_incomplete(es):
    # The CBDB lists dates 1-12 except 13's neighbour: the frame's last date is 14, and date 13 is not listed
    frame = make_frame(n_dates=14)
    frame.sensing_datetimes.pop(12)       # date 13 is left out; the CBDB lists 1-12 and 14
    historical_run(es)
    evaluator = make_evaluator(es, {FRAME: frame})
    ingest(es, evaluator, 11)
    ingest(es, evaluator, 12)

    excluded = ingest(es, evaluator, 13)
    later = ingest(es, evaluator, 14)

    assert excluded[c.DB_EXCLUDED] is True
    assert not excluded[c.IS_COMPLETE] and not excluded.get(c.SUPERSEDED_BY)
    assert excluded[c.DATES_COMPLETE] == K - 1
    assert later[c.WINDOW_SENSING_DATES] == [ymd(n) for n in (9, 10, 11, 12, 14)]


def test_a_date_after_the_cbdb_ends_is_ordinary_forward_work_even_if_it_follows_a_left_out_one(es):
    frame = make_frame(n_dates=12)
    historical_run(es)
    evaluator = make_evaluator(es, {FRAME: frame})
    ingest(es, evaluator, 11)
    ingest(es, evaluator, 12)

    meta = ingest(es, evaluator, 13)      # past the frame's last CBDB date: not left out

    assert meta[c.DB_EXCLUDED] is False
    assert meta[c.IS_COMPLETE]


@pytest.mark.parametrize("switch, expected_superseded", [
    ({"processing_mode": False}, None),
    ({"processing_mode": True}, c.SUPERSEDED_BY_HISTORICAL_PROCESSING),
], ids=["switch-off", "switch-on"])
def test_the_processing_mode_switch_decides_whether_historical_dates_are_left_alone(es, switch, expected_superseded):
    historical_run(es)
    evaluator = make_evaluator(es, **switch)

    meta = ingest(es, evaluator, 8)

    assert meta.get(c.SUPERSEDED_BY) == expected_superseded


def test_with_the_exclusion_switch_off_a_left_out_date_is_a_normal_date(es):
    frame = make_frame(n_dates=14)
    frame.sensing_datetimes.pop(12)
    historical_run(es)
    evaluator = make_evaluator(es, {FRAME: frame}, cbdb_exclusion=False)
    ingest(es, evaluator, 11)
    ingest(es, evaluator, 12)

    meta = ingest(es, evaluator, 13)

    assert meta[c.DB_EXCLUDED] is False
    assert meta[c.IS_COMPLETE]


def test_a_frame_not_in_the_cbdb_gets_no_state_config(es):
    historical_run(es)
    evaluator = make_evaluator(es, frames={})

    assert ingest(es, evaluator, 11) is None
    assert es.configs == {}


# ---------------------------------------------------------------------------------------------------------------
# GUNWs
# ---------------------------------------------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def gunw_selection(monkeypatch):
    """Stands in for the CMR lookup of GUNWs, whose arguments it records. Every complete window gets one GUNW."""
    calls = []

    def fake_select(frame_id, mode, gslcs, token, cmr, settings, log=None):
        calls.append(sorted(g.sensing_start.strftime("%Y%m%d") for g in gslcs))
        return [{"s3_url": f"s3://asf/gunw_{len(gslcs)}.h5"}]

    monkeypatch.setattr(evaluator_mod, "select_gunw_granules", fake_select)
    monkeypatch.setattr(evaluator_mod, "get_cmr_token", lambda *args, **kwargs: ("cmr.example", "token", None, None, None))
    return calls


def test_gunws_are_selected_over_the_gslcs_the_job_will_use_without_the_one_overlapping_a_compressed_gslc(
        es, gunw_selection):
    historical_run(es)
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    # Window 7-11, and date 10 is where group 2's compressed GSLC ends: GUNWs are looked up for 7, 8, 9 and 11
    assert gunw_selection[-1] == [ymd(n) for n in (7, 8, 9, 11)]
    assert meta[c.PRODUCT_PATHS][c.GUNW_DATASET_TYPE] == ["s3://asf/gunw_4.h5"]


def test_gunws_are_not_looked_up_for_a_window_that_is_not_complete(es, gunw_selection):
    historical_run(es)
    del es.catalog[-1]
    evaluator = make_evaluator(es)

    meta = ingest(es, evaluator, 11)

    assert gunw_selection == []
    assert meta[c.PRODUCT_PATHS][c.GUNW_DATASET_TYPE] == []


def test_gunws_are_not_looked_up_for_a_superseded_state_config(es, gunw_selection):
    historical_run(es)
    evaluator = make_evaluator(es)

    ingest(es, evaluator, 8)

    assert gunw_selection == []


def test_a_window_with_no_compressed_gslc_looks_up_gunws_for_all_its_gslcs(es, gunw_selection):
    frames = {SHORT_FRAME: make_frame(SHORT_FRAME, n_dates=K - 1)}
    evaluator = make_evaluator(es, frames)
    for n in range(K, 2 * K - 1):
        ingest(es, evaluator, n, frame_id=SHORT_FRAME)
    assert gunw_selection == []

    ingest(es, evaluator, 2 * K - 1, frame_id=SHORT_FRAME)

    assert gunw_selection[-1] == [ymd(n) for n in range(K, 2 * K)]


# ---------------------------------------------------------------------------------------------------------------
# The smoke test's expectations (make_smoke_inputs.py's ForwardSim) against this evaluator
# ---------------------------------------------------------------------------------------------------------------

import importlib.util  # noqa: E402
import json  # noqa: E402
from pathlib import Path  # noqa: E402

SMOKE_DIR = Path(__file__).parents[3] / "cluster_provisioning" / "dev-e2e-pge-DISP_NI"


def load_smoke_inputs():
    spec = importlib.util.spec_from_file_location("make_smoke_inputs", SMOKE_DIR / "make_smoke_inputs.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def granule_of(date, frame_id, cycle):
    track, frame = divmod(frame_id, 176)
    return (f"NISAR_L2_PR_GSLC_{cycle:03d}_{track + 1:03d}_A_{frame + 1:03d}_4005_DHDH_A_{date}T155041_{date}T155058_"
            f"P05023_N_F_J_001")


class Replay:
    """Plays a smoke test plan's ingest steps against the evaluator, finishing the jobs that fire after each step."""

    def __init__(self, es, plan, frame_id, k, m):
        self.es, self.plan, self.frame_id, self.k, self.m = es, plan, frame_id, k, m
        self.frame = NisarFrame(frame_number=frame_id, nisar_frames={"151_?_011"}, mode="4005", coverage="F",
                                sensing_datetimes=[datetime.strptime(d, "%Y%m%d") for d in plan["cbdb"]])
        self.cycle = {}
        self.published = set()

    def evaluator(self):
        return make_evaluator(self.es, {self.frame_id: self.frame}, k=self.k, m=self.m)

    def cycle_of(self, date):
        return self.cycle.setdefault(date, FIRST_CYCLE + len(self.cycle))

    def ingest(self, dates):
        for date in sorted(dates):
            granule = granule_of(date, self.frame_id, self.cycle_of(date))
            hit = {"_id": granule, "_source": {"dataset": "L2_GSLC_NI", "metadata": {
                c.FRAME_ID: self.frame_id, c.GSLC_NISAR_FRAME: "151_A_011", c.ACQUISITION_CYCLE: self.cycle_of(date),
                c.SENSING_DATE: date, c.GSLC_MODE: "4005", c.GSLC_POLARIZATION: "DHDH", c.GSLC_COVERAGE: "F",
                c.GSLC_PRODUCT_S3_PATHS: [f"s3://asf/{granule}.h5"], c.BOUNDING_BOX: FOOTPRINT}}}
            if any(h["_id"] == granule for h in self.es.forward):
                continue
            self.es.forward.append(hit)
            self.evaluator().evaluate(granule, hit["_source"]["metadata"], c.GSLC_DATASET_TYPE)
        self.finish_jobs()

    def publish(self, last_date, first_date):
        name = (f"OPERA_L2_COMPRESSED-GSLC-NI_4005_{self.frame_id:05d}_DH_{last_date}T000000Z_{first_date}T000000Z_"
                f"{last_date}T000000Z_20261028T153405Z_v1.0")
        self.es.compressed.append({"_id": name, "_source": {"metadata": {
            "frame_id": self.frame_id, "product_s3_paths": [f"s3://lts/{name}/{name}.h5"]}}})
        self.published.add(last_date)
        self.evaluator().evaluate(name, {c.FRAME_ID: self.frame_id}, c.COMPRESSED_GSLC_DATASET_TYPE)

    def finish_jobs(self):
        """Every job that fired and saves a compressed GSLC finishes, publishing it, until none is left."""
        while True:
            new = sorted(meta[c.SENSING_DATE] for meta in self.es.configs.values()
                         if meta[c.IS_COMPLETE] and meta[c.COMPRESSED_GSLC_FINAL] and meta[c.SAVE_COMPRESSED_SLC]
                         and not meta.get(c.SUPERSEDED_BY) and meta[c.SENSING_DATE] not in self.published)
            if not new:
                return
            self.publish(new[0], new[0])

    def finish_historical_run(self, n_whole):
        for group in range(n_whole):
            for date in self.plan["cbdb"][group * self.k:(group + 1) * self.k]:
                self.es.catalog.append({"_id": f"{date}", "_source": {
                    "frame_id": self.frame_id, "granule_id": granule_of(date, self.frame_id, self.cycle_of(date)),
                    "acquisition_ts": f"{date[:4]}-{date[4:6]}-{date[6:]}T15:50:41",
                    "acquisition_cycle": self.cycle_of(date), "nisar_frame": "151_A_011", "polarization": "DHDH",
                    "mode": "4005", "coverage": "F",
                    "s3_url": f"s3://asf/{granule_of(date, self.frame_id, self.cycle_of(date))}.h5",
                    "bounding_box": FOOTPRINT}})
        for group in range(n_whole):
            last = self.plan["cbdb"][group * self.k + self.k - 1]
            self.publish(last, self.plan["cbdb"][group * self.k])
        self.finish_jobs()


@pytest.mark.parametrize("frame_id", [26410, 13217, 8109, 60])
def test_the_smoke_tests_expectations_are_what_the_evaluator_does(es, frame_id, tmp_path):
    smoke = load_smoke_inputs()
    with open(SMOKE_DIR / "disp_ni_smoke_frame_db.json") as f:
        timestamps = json.load(f)["data"][str(frame_id)]["sensing_time_list"]
    plan = smoke.build_frame_plan(frame_id, timestamps, K, M)
    plan_json = {"cbdb": plan.cbdb, "steps": plan.steps}
    replay = Replay(es, plan_json, frame_id, K, M)
    n_whole = plan.sim.n_whole

    steps = list(plan.steps)
    if steps and steps[0]["phase"] == "during_walk":
        replay.ingest(steps.pop(0)["dates"])
    replay.finish_historical_run(n_whole)
    for step in steps:
        replay.ingest(step["dates"])

    actual = {meta[c.SENSING_DATE]: meta for meta in es.configs.values() if meta[c.FRAME_ID] == frame_id}
    for date, expected in plan.sim.configs.items():
        meta = actual[date]
        assert (meta[c.IS_COMPLETE] and meta[c.COMPRESSED_GSLC_FINAL] and not meta.get(c.SUPERSEDED_BY)) == \
            expected.fires, date
        assert meta[c.SAVE_COMPRESSED_SLC] == expected.save, date
        assert meta.get(c.SUPERSEDED_BY) == expected.superseded, date
        assert meta[c.DATES_COMPLETE] == expected.dates_complete, date
        assert meta[c.WINDOW_SENSING_DATES] == expected.window, date
        assert len(meta[c.COMPRESSED_GSLC_IDS]) == len(expected.compressed_last_dates), date
        assert meta[c.DB_EXCLUDED] == expected.db_excluded, date

    counts = smoke.forward_counts(plan, K)
    fired = [m for m in actual.values()
             if m[c.IS_COMPLETE] and m[c.COMPRESSED_GSLC_FINAL] and not m.get(c.SUPERSEDED_BY)]
    assert len(fired) == len(plan.sim.fired)
    assert counts["L2_GSLC_COMPRESSED"] == n_whole + sum(1 for m in fired if m[c.SAVE_COMPRESSED_SLC])

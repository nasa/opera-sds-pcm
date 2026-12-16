"""k-set walk of the DISP-NI historical processing daemon.

Each frame's sensing dates are submitted k at a time, and a k-set waits until the compressed
GSLCs of the k-sets before it are cataloged. A waiting frame keeps its cursor and records when it
started waiting, so a frame that will never be unblocked is visible to the operator instead of
silently stalling the campaign. Only gslc_query_hist batch procs are touched.

With DISP_NI_PROCESSING_MODE_ENABLED the dates left after a frame's last whole k-set are handed to forward
processing one at a time, and a frame with fewer than k dates is no_run: nothing is handed over. The tests
up to the "leftover dates" section run with the switch off, which is the walk before forward processing existed.
"""

import sys
import types
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# The tool reaches the HySDS/PCM ES connection at module scope; those live only on a cluster.
for _cluster_module in ("hysds", "hysds.celery", "hysds_commons", "hysds_commons.elasticsearch_utils",
                        "pcm_commons", "pcm_commons.query", "pcm_commons.query.ancillary_utility"):
    sys.modules.setdefault(_cluster_module, MagicMock())

from data_subscriber.gslc.gslc_utils import NisarFrame, process_disp_ni_frame_db  # noqa: E402
import tools.run_disp_ni_historical_processing as hist  # noqa: E402

DISP_NI_DB = str(Path(__file__).parents[1] / "data_subscriber" / "test_data" / "opera-nisar-disp-consistent-gslc.json")
FRAME_DB = process_disp_ni_frame_db(DISP_NI_DB)

K = 5
M = 6
FRAME = 26410
DATES = FRAME_DB[FRAME].sensing_datetimes
NOW = datetime(2026, 10, 20, 12, 0, 0)
ARGS = types.SimpleNamespace(dry_run=False)


@pytest.fixture(autouse=True)
def job_release(monkeypatch):
    monkeypatch.setattr(hist, "JOB_RELEASE", "test-release")


@pytest.fixture(autouse=True)
def leftovers_off(monkeypatch):
    monkeypatch.setattr(hist.gslc_utils, "disp_ni_processing_mode_enabled", lambda: False)


@pytest.fixture
def leftovers_on(monkeypatch):
    monkeypatch.setattr(hist.gslc_utils, "disp_ni_processing_mode_enabled", lambda: True)


@pytest.fixture
def submitted(monkeypatch):
    jobs = []

    def fake_submit(job_name, job_spec, job_params, queue, tags, priority=0):
        jobs.append(types.SimpleNamespace(name=job_name, spec=job_spec, params=job_params, queue=queue, tags=tags))
        return f"job-{len(jobs)}"

    monkeypatch.setattr(hist, "submit_job", fake_submit)
    return jobs


class FakeEs:
    """In-memory GRQ: answers compressed-GSLC lookups and merges batch proc updates like the real one."""

    def __init__(self):
        self.published = set()   # (frame_id, YYYY-MM-DD of the compressed GSLC's last date)
        self.docs = {}
        self.state_configs = {}  # (frame_id, YYYYMMDD) -> metadata of the state config of k=K, m=M

    def query(self, index=None, body=None):
        if index == hist.STATE_CONFIG_ES_INDEX_PATTERN:
            wanted = {key: value for clause in body["query"]["bool"]["must"] for key, value in clause["term"].items()}
            meta = self.state_configs.get((wanted["metadata.frame_id"], str(wanted["metadata.sensing_date"])))
            if meta is None or (wanted["metadata.k"], wanted["metadata.m"]) != (meta["k"], meta["m"]):
                return []
            return [{"_source": {"metadata": meta}}]

        frame_term, date_range = body["query"]["bool"]["must"]
        key = (frame_term["term"]["metadata.frame_id"], date_range["range"]["metadata.last_date_time"]["gte"][:10])
        return [{"_id": str(key)}] if key in self.published else []

    def update_document(self, id=None, body=None, index=None):
        doc = self.docs.setdefault(id, {})
        for key, value in body["doc"].items():
            if isinstance(value, dict) and isinstance(doc.get(key), dict):
                doc[key].update(value)
            else:
                doc[key] = value

    def publish_through(self, frame_id, position):
        """Publish the compressed GSLC of every k-set that ends before this position."""
        for end in range(K - 1, position, K):
            self.published.add((frame_id, FRAME_DB[frame_id].sensing_datetimes[end].strftime("%Y-%m-%d")))


def make_proc(**overrides):
    proc = {
        "enabled": True,
        "label": "disp_ni_hist",
        "processing_mode": "historical",
        "job_type": hist.JOB_TYPE,
        "job_queue": "opera-job_worker-gslc_data_query_hist",
        "download_job_queue": "opera-job_worker-gslc_data_download_hist",
        "include_regions": "north_america_opera",
        "exclude_regions": "",
        "chunk_size": 1,
        "k": K,
        "m": M,
        "frames": [FRAME],
        "data_start_date": "2025-07-01T00:00:00",
        "data_end_date": "2028-01-01T00:00:00",
        "wait_between_acq_cycles_mins": 0,
    }
    proc.update(overrides)
    return proc


def make_p(**overrides):
    return types.SimpleNamespace(**make_proc(**overrides))


def run_once(es, proc, args=ARGS, now=NOW, frame_db=FRAME_DB):
    return hist.proc_once(es, [{"_id": "bp1", "_source": proc}], args, frame_db, now=now)


# ---------------------------------------------------------------------------
# one k-set
# ---------------------------------------------------------------------------

def test_initial_frame_states_start_every_frame_at_its_first_date():
    assert hist.generate_initial_frame_states([[26410, 26411], 12573], FRAME_DB) == \
        {"26410": 0, "26411": 0, "12573": 0}


@pytest.mark.parametrize("k_set, m", [(1, 1), (2, 2), (5, 5)])
def test_k_set_window_covers_its_k_dates_and_m_ramps_up(k_set, m):
    position = (k_set - 1) * K
    es = FakeEs()
    es.publish_through(FRAME, position)

    action = hist.form_job_params(make_p(), FRAME, position, es, FRAME_DB)

    assert action.submit is True
    assert action.next_position == position + K
    assert action.job_spec == "job-gslc_query_hist:test-release"
    assert action.job_params["start_datetime"] == \
        f"--start-date={hist.convert_datetime(DATES[position] - timedelta(minutes=30))}"
    assert action.job_params["end_datetime"] == \
        f"--end-date={hist.convert_datetime(DATES[position + K - 1] + timedelta(minutes=30))}"
    assert action.job_params["m"] == f"--m={m}"
    assert action.job_params["k"] == f"--k={K}"
    assert action.job_params["frame_id"] == f"--frame-id={FRAME}"
    assert action.job_params["provider"] == "--provider=ASF"
    assert action.job_params["processing_mode"] == "--processing-mode=historical"
    assert action.job_params["include_regions"] == "--include-regions=north_america_opera"
    assert "exclude_regions" not in action.job_params
    assert action.job_params["no_schedule_download"] == ""


def test_the_query_job_is_told_which_gslc_collection_to_use(monkeypatch):
    # run_disp_ni_historical_processing.py reads DISP_NI.GSLC_COLLECTION once at startup and sends it as a flag, like
    # the job's other parameters, so the job script and the subscriber read no settings for it
    monkeypatch.setattr(hist, "GSLC_COLLECTION", "NISAR_L2_GSLC_PROVISIONAL_V1")

    action = hist.form_job_params(make_p(), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.job_params["gslc_collection"] == "--collection-shortname=NISAR_L2_GSLC_PROVISIONAL_V1"


def test_the_gslc_collection_defaults_to_the_validated_one():
    # Until the main block reads the setting, and for a settings.yaml that lacks it
    assert hist.GSLC_COLLECTION == "NISAR_L2_GSLC_V1"
    action = hist.form_job_params(make_p(), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.job_params["gslc_collection"] == "--collection-shortname=NISAR_L2_GSLC_V1"


def test_no_schedule_download_on_the_batch_proc_reaches_the_query_job():
    action = hist.form_job_params(make_p(no_schedule_download=True), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.job_params["no_schedule_download"] == "--no-schedule-download"


def test_k_set_waits_for_the_previous_compressed_gslc_and_keeps_its_cursor():
    action = hist.form_job_params(make_p(), FRAME, K, FakeEs(), FRAME_DB)

    assert action.submit is False
    assert action.blocked is True
    assert action.next_position == K
    assert action.finished is False


def test_frame_finishes_when_fewer_than_k_dates_are_left():
    position = len(DATES) - K + 1   # 36 dates, k=5: only 4 left

    action = hist.form_job_params(make_p(), FRAME, position, FakeEs(), FRAME_DB)

    assert action.submit is False
    assert action.finished is True


def test_frame_finishes_at_the_data_end_date():
    end = (DATES[K + 2]).strftime(hist.ES_DATETIME_FORMAT)
    es = FakeEs()
    es.publish_through(FRAME, K)

    action = hist.form_job_params(make_p(data_end_date=end), FRAME, K, es, FRAME_DB)

    assert action.submit is False
    assert action.finished is True


def test_last_full_k_set_is_marked_finished_when_submitted():
    position = 4 * K   # dates 20-24 of 26: no full k-set after it
    es = FakeEs()
    es.publish_through(FRAME, position)

    action = hist.form_job_params(make_p(), FRAME, position, es, FRAME_DB)

    assert action.submit is True
    assert action.finished is True


def test_every_k_set_before_the_data_start_date_is_stepped_over_in_one_round():
    start = (DATES[2 * K] - timedelta(hours=1)).strftime(hist.ES_DATETIME_FORMAT)
    es = FakeEs()
    es.publish_through(FRAME, 2 * K)   # an earlier run made the compressed GSLCs of the skipped k-sets

    action = hist.form_job_params(make_p(data_start_date=start), FRAME, 0, es, FRAME_DB)

    assert action.submit is True
    assert action.next_position == 3 * K
    assert action.job_params["start_datetime"] == \
        f"--start-date={hist.convert_datetime(DATES[2 * K] - timedelta(minutes=30))}"


def test_a_k_set_is_judged_by_its_first_date_not_its_query_window():
    """The query window opens 30 minutes before the first date, so a start date just before that date
    must not skip the k-set."""
    start = (DATES[0] - timedelta(minutes=10)).strftime(hist.ES_DATETIME_FORMAT)

    action = hist.form_job_params(make_p(data_start_date=start), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.submit is True
    assert action.next_position == K


def test_a_k_set_waiting_on_compressed_gslcs_from_skipped_k_sets_says_so(caplog):
    start = (DATES[K] - timedelta(hours=1)).strftime(hist.ES_DATETIME_FORMAT)

    action = hist.form_job_params(make_p(data_start_date=start), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.submit is False
    assert action.blocked is True
    assert action.next_position == K
    assert "which this batch proc skips" in caplog.text


def test_a_frame_whose_k_sets_all_start_before_the_data_start_date_is_finished():
    start = (DATES[-1] + timedelta(days=1)).strftime(hist.ES_DATETIME_FORMAT)

    action = hist.form_job_params(make_p(data_start_date=start), FRAME, 0, FakeEs(), FRAME_DB)

    assert action.submit is False
    assert action.finished is True
    assert action.next_position == len(DATES)


def test_frame_missing_from_the_frame_database_is_finished_rather_than_crashing():
    action = hist.form_job_params(make_p(), 99999, 0, FakeEs(), FRAME_DB)

    assert action.submit is False
    assert action.finished is True


# ---------------------------------------------------------------------------
# proc_once
# ---------------------------------------------------------------------------

def test_proc_once_submits_the_first_k_set_and_records_progress(submitted):
    es = FakeEs()

    assert run_once(es, make_proc()) is True

    assert len(submitted) == 1
    assert submitted[0].queue == "opera-job_worker-gslc_data_query_hist"
    assert submitted[0].tags == ["data-subscriber-query-timer", "historical_processing"]
    doc = es.docs["bp1"]
    assert doc["frame_states"] == {str(FRAME): K}
    assert doc["last_run_date"] == NOW.strftime(hist.ES_DATETIME_FORMAT)
    assert doc["frame_completion_percentages"] == {str(FRAME): round(K / 25 * 100)}   # 26 dates, 25 in full k-sets
    assert doc["last_processed_datetimes"] == {str(FRAME): DATES[K - 1]}
    assert doc["frame_blocked_since"] == {}
    assert "enabled" not in doc


def test_progress_counts_from_the_first_k_set_the_walk_acts_on(submitted):
    """k-sets skipped as before data_start_date are neither work to do nor work done."""
    es = FakeEs()
    proc = make_proc(data_start_date=(DATES[K] - timedelta(hours=1)).strftime(hist.ES_DATETIME_FORMAT))

    run_once(es, proc)
    assert submitted == []
    doc = es.docs["bp1"]
    assert doc["frame_states"] == {str(FRAME): K}   # the skip is saved though the next k-set waits
    assert doc["frame_completion_percentages"] == {str(FRAME): 0}
    assert doc["last_processed_datetimes"] == {str(FRAME): None}

    es.publish_through(FRAME, K)
    run_once(es, {**proc, "frame_states": doc["frame_states"]})
    assert len(submitted) == 1
    assert es.docs["bp1"]["frame_states"] == {str(FRAME): 2 * K}
    assert es.docs["bp1"]["frame_completion_percentages"] == {str(FRAME): round(K / 20 * 100)}   # 25 - 5 dates
    assert es.docs["bp1"]["last_processed_datetimes"] == {str(FRAME): DATES[2 * K - 1]}


def test_blocked_frame_records_when_it_started_waiting_and_clears_it_once_submitted(submitted):
    es = FakeEs()
    proc = make_proc(frame_states={str(FRAME): K})

    run_once(es, proc)
    assert submitted == []
    assert es.docs["bp1"]["frame_blocked_since"] == {str(FRAME): NOW.strftime(hist.ES_DATETIME_FORMAT)}
    assert "frame_states" not in es.docs["bp1"]   # the cursor stays put

    later = NOW + timedelta(hours=5)
    run_once(es, {**proc, "frame_blocked_since": es.docs["bp1"]["frame_blocked_since"]}, now=later)
    assert es.docs["bp1"]["frame_blocked_since"] == {str(FRAME): NOW.strftime(hist.ES_DATETIME_FORMAT)}

    es.publish_through(FRAME, K)
    run_once(es, {**proc, "frame_blocked_since": es.docs["bp1"]["frame_blocked_since"]},
             now=later + timedelta(hours=1))
    assert len(submitted) == 1
    assert es.docs["bp1"]["frame_blocked_since"] == {str(FRAME): None}
    assert es.docs["bp1"]["frame_states"] == {str(FRAME): 2 * K}


def test_proc_once_walks_a_frame_to_the_end_and_disables_the_batch_proc(submitted):
    es = FakeEs()
    proc = make_proc()

    for _ in range(10):
        if es.docs.get("bp1", {}).get("enabled") is False:
            break
        position = es.docs.get("bp1", {}).get("frame_states", {}).get(str(FRAME), 0)
        es.publish_through(FRAME, position)   # the DISP-NI job of the previous k-set completed
        run_once(es, {**proc, **{k: v for k, v in es.docs.get("bp1", {}).items() if k == "frame_states"}})

    assert len(submitted) == 5   # 26 dates, k=5: five full k-sets, one date left over
    assert [j.params["m"] for j in submitted] == [f"--m={m}" for m in (1, 2, 3, 4, 5)]
    assert es.docs["bp1"]["frame_states"] == {str(FRAME): 5 * K}
    assert es.docs["bp1"]["progress_percentage"] == 100
    assert es.docs["bp1"]["enabled"] is False


def test_failed_submission_keeps_the_cursor_and_the_batch_proc_enabled(monkeypatch):
    monkeypatch.setattr(hist, "submit_job", MagicMock(side_effect=Exception("mozart down")))
    es = FakeEs()
    position = 4 * K
    es.publish_through(FRAME, position)

    assert run_once(es, make_proc(frame_states={str(FRAME): position})) is False

    assert "frame_states" not in es.docs["bp1"]
    assert "enabled" not in es.docs["bp1"]


def test_dry_run_submits_nothing_and_writes_nothing(submitted):
    es = FakeEs()

    run_once(es, make_proc(), args=types.SimpleNamespace(dry_run=True))

    assert submitted == []
    assert es.docs == {}


@pytest.mark.parametrize("overrides", [{"job_type": "cslc_query_hist"}, {"enabled": False}],
                         ids=["disp_s1_batch_proc", "disabled"])
def test_other_and_disabled_batch_procs_are_left_alone(submitted, overrides):
    es = FakeEs()

    run_once(es, make_proc(**overrides))

    assert submitted == []
    assert es.docs == {}


def test_batch_proc_waits_between_runs(submitted):
    es = FakeEs()

    run_once(es, make_proc(wait_between_acq_cycles_mins=10,
                           last_run_date=(NOW - timedelta(minutes=5)).strftime(hist.ES_DATETIME_FORMAT)))

    assert submitted == []
    assert es.docs == {}


# ---------------------------------------------------------------------------
# leftover dates: the dates after a frame's last whole k-set go to forward processing
# ---------------------------------------------------------------------------

def frame_db_of(n_dates):
    """Frame 26410 cut to its first n_dates, so a test can pick how many dates are left after the k-sets."""
    frame = FRAME_DB[FRAME]
    return {FRAME: NisarFrame(frame_number=FRAME, nisar_frames=frame.nisar_frames, mode=frame.mode,
                              coverage=frame.coverage, sensing_datetimes=frame.sensing_datetimes[:n_dates])}


def state_config(date, **overrides):
    meta = {"k": K, "m": M, "sensing_date": date.strftime("%Y%m%d"), "is_complete": True,
            "compressed_gslc_final": True, "save_compressed_slc": False, "dates_complete": K, "dates_expected": K}
    meta.update(overrides)
    return meta


def leftover_action(es, position, frame_db, now=NOW, p=None):
    return hist.form_job_params(p or make_p(), FRAME, position, es, frame_db, now=now, leftovers_enabled=True)


def inflight_p(position, frame_db, **inflight):
    submitted_at = inflight.pop("submitted_at", NOW)
    entry = {"position": position, "sensing_date": frame_db[FRAME].sensing_datetimes[position].strftime("%Y%m%d"),
             "submitted_at": submitted_at.strftime(hist.ES_DATETIME_FORMAT), "job_id": "j1", "signature": None,
             "stable_since": None, **inflight}
    return make_p(forward_inflight={str(FRAME): entry})


def test_the_last_k_set_is_not_finished_while_leftover_dates_remain(leftovers_on):
    db = frame_db_of(23)   # four k-sets, then three leftover dates
    es = FakeEs()
    es.publish_through(FRAME, 3 * K)

    action = hist.form_job_params(make_p(), FRAME, 3 * K, es, db, now=NOW, leftovers_enabled=True)

    assert action.submit is True
    assert action.finished is False


def test_the_last_k_set_is_finished_when_no_date_is_left_over(leftovers_on):
    db = frame_db_of(20)
    es = FakeEs()
    es.publish_through(FRAME, 3 * K)

    action = hist.form_job_params(make_p(), FRAME, 3 * K, es, db, now=NOW, leftovers_enabled=True)

    assert action.submit is True
    assert action.finished is True


def test_a_leftover_date_is_handed_over_as_a_catalog_ingest_for_its_day():
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 20)
    date = db[FRAME].sensing_datetimes[20]

    action = leftover_action(es, 20, db)

    assert action.submit is True
    assert action.next_position == 20, "only a terminal disposition advances a leftover date"
    assert action.finished is False
    assert action.job_spec == "job-gslc_catalog_ingest:test-release"
    assert action.job_queue == "opera-job_worker-catalog_ingest"
    assert action.job_params == {
        "frame_ids": str(FRAME), "use_temporal": "true",
        "start_date": f"{date:%Y-%m-%d}T00:00:00Z", "end_date": f"{date:%Y-%m-%d}T23:59:59Z"}
    assert action.job_name == f"gslc_catalog_ingest-disp_ni_hist_f{FRAME}-{date:%Y%m%d}"
    assert action.inflight == {"position": 20, "sensing_date": f"{date:%Y%m%d}", "submitted_at": "2026-10-20T12:00:00",
                               "job_id": None, "signature": None, "stable_since": None}


def test_a_forward_job_queue_on_the_batch_proc_takes_the_leftover_ingest():
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 20)

    action = leftover_action(es, 20, db, p=make_p(forward_job_queue="opera-job_worker-special"))

    assert action.job_queue == "opera-job_worker-special"


def test_a_leftover_date_waits_for_the_compressed_gslcs_of_the_k_sets_before_it():
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 15)   # the last k-set's compressed GSLC is not published yet

    action = leftover_action(es, 20, db)

    assert action.submit is False and action.blocked is True
    assert action.next_position == 20


def test_a_leftover_date_stays_in_flight_until_its_state_config_decides(monkeypatch):
    db = frame_db_of(23)
    es = FakeEs()
    p = inflight_p(20, db)

    action = leftover_action(es, 20, db, now=NOW + timedelta(minutes=5), p=p)

    assert action.submit is False and action.next_position == 20 and action.clear_inflight is False
    assert action.inflight["position"] == 20


@pytest.mark.parametrize("meta, expected", [
    ({}, "fire"),
    ({"save_compressed_slc": True}, "fire-boundary"),
    ({"superseded_by": "historical_processing"}, "superseded"),
], ids=["fires", "fires-and-saves-a-compressed-gslc", "superseded"])
def test_a_leftover_date_is_done_when_its_state_config_fires_or_is_superseded(meta, expected):
    db = frame_db_of(23)
    es = FakeEs()
    date = db[FRAME].sensing_datetimes[20]
    es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(date, **meta)
    if expected == "superseded":
        es.state_configs[(FRAME, f"{date:%Y%m%d}")]["is_complete"] = False

    action = leftover_action(es, 20, db, p=inflight_p(20, db))

    assert action.next_position == 21 and action.clear_inflight is True and action.finished is False


def test_the_last_leftover_date_finishes_the_frame():
    db = frame_db_of(23)
    es = FakeEs()
    date = db[FRAME].sensing_datetimes[22]
    es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(date)

    action = leftover_action(es, 22, db, p=inflight_p(22, db))

    assert action.next_position == 23 and action.finished is True


def test_a_state_config_of_another_k_or_m_is_not_the_one_the_batch_proc_waits_for():
    # The evaluator's rule kwargs were not patched to the batch proc's k and m
    db = frame_db_of(23)
    es = FakeEs()
    date = db[FRAME].sensing_datetimes[20]
    es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(date, k=15, m=6)

    action = leftover_action(es, 20, db, now=NOW + timedelta(minutes=5), p=inflight_p(20, db))

    assert action.next_position == 20 and action.clear_inflight is False


def test_a_leftover_date_in_flight_for_hours_marks_the_frame_stalled():
    db = frame_db_of(23)
    es = FakeEs()
    p = inflight_p(20, db, submitted_at=NOW - timedelta(minutes=hist.DEFAULT_FORWARD_STALL_MINS + 1))

    action = leftover_action(es, 20, db, p=p)

    assert "leftover date" in action.stall_reason and "in flight for 241 minutes" in action.stall_reason
    assert action.next_position == 20


def test_a_window_that_stops_filling_ends_the_leftover_date_as_no_fire():
    db = frame_db_of(23)
    es = FakeEs()
    date = db[FRAME].sensing_datetimes[20]
    es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(
        date, is_complete=False, dates_complete=3, completeness_reason="K-window incomplete: 3/5 GSLCs found")
    p = inflight_p(20, db)

    first = leftover_action(es, 20, db, now=NOW + timedelta(minutes=1), p=p)
    assert first.next_position == 20 and first.inflight["signature"].startswith("3|")

    p = make_p(forward_inflight={str(FRAME): first.inflight})
    still = leftover_action(es, 20, db, now=NOW + timedelta(minutes=10), p=p)
    assert still.next_position == 20

    settled = leftover_action(es, 20, db, now=NOW + timedelta(minutes=1 + hist.DEFAULT_FORWARD_SETTLE_MINS), p=p)
    assert settled.next_position == 21 and settled.clear_inflight is True


def test_a_full_window_that_is_not_ready_is_waited_for_not_given_up_on():
    # Complete dates but compressed GSLCs not locked in yet: the wait ends when a compressed GSLC publishes
    db = frame_db_of(23)
    es = FakeEs()
    date = db[FRAME].sensing_datetimes[20]
    es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(date, compressed_gslc_final=False)
    p = inflight_p(20, db)

    action = leftover_action(es, 20, db, now=NOW + timedelta(hours=3), p=p)

    assert action.next_position == 20 and action.clear_inflight is False


def test_a_leftover_date_before_the_data_start_date_is_stepped_over():
    db = frame_db_of(23)
    start = (db[FRAME].sensing_datetimes[21] - timedelta(hours=1)).strftime(hist.ES_DATETIME_FORMAT)

    action = leftover_action(FakeEs(), 20, db, p=make_p(data_start_date=start))

    assert action.submit is False and action.next_position == 21 and action.finished is False


def test_a_leftover_date_after_the_data_end_date_finishes_the_frame():
    db = frame_db_of(23)
    end = (db[FRAME].sensing_datetimes[19]).strftime(hist.ES_DATETIME_FORMAT)

    action = leftover_action(FakeEs(), 20, db, p=make_p(data_end_date=end))

    assert action.submit is False and action.finished is True


def test_a_frame_with_fewer_than_k_dates_hands_nothing_over_and_is_finished():
    db = frame_db_of(K - 1)

    action = leftover_action(FakeEs(), 0, db)

    assert action.submit is False and action.finished is True and action.blocked is False
    assert action.next_position == 0


def test_with_the_switch_off_nothing_is_handed_over():
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 20)

    action = hist.form_job_params(make_p(), FRAME, 20, es, db, now=NOW, leftovers_enabled=False)

    assert action.submit is False and action.finished is True


def test_proc_once_walks_a_frame_through_its_leftover_dates_and_only_then_disables_the_batch_proc(
        submitted, leftovers_on):
    db = frame_db_of(23)
    es = FakeEs()
    proc = make_proc()
    later = NOW
    for _ in range(40):
        if es.docs.get("bp1", {}).get("enabled") is False:
            break
        stored = es.docs.get("bp1", {})
        position = stored.get("frame_states", {}).get(str(FRAME), 0)
        es.publish_through(FRAME, min(position, 4 * K))   # each k-set's job completed
        if position >= 4 * K and position < 23:
            date = db[FRAME].sensing_datetimes[position]   # the evaluator decided the in-flight date
            es.state_configs[(FRAME, f"{date:%Y%m%d}")] = state_config(date)
        run_once(es, {**proc, **{key: value for key, value in stored.items()
                                 if key in ("frame_states", "forward_inflight", "stalled_frames")}},
                 now=later, frame_db=db)
        later += timedelta(minutes=1)

    kinds = [job.spec.split(":")[0] for job in submitted]
    assert kinds == ["job-gslc_query_hist"] * 4 + ["job-gslc_catalog_ingest"] * 3
    assert es.docs["bp1"]["frame_states"] == {str(FRAME): 23}
    assert es.docs["bp1"]["enabled"] is False
    assert es.docs["bp1"]["progress_percentage"] == 100
    assert es.docs["bp1"]["forward_inflight"] == {str(FRAME): None}


def test_proc_once_records_the_leftover_date_in_flight_with_its_job_id(submitted, leftovers_on):
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 20)

    run_once(es, make_proc(frame_states={str(FRAME): 20}), frame_db=db)

    assert len(submitted) == 1 and submitted[0].queue == "opera-job_worker-catalog_ingest"
    inflight = es.docs["bp1"]["forward_inflight"][str(FRAME)]
    assert inflight["position"] == 20 and inflight["job_id"] == "job-1"
    assert "frame_states" not in es.docs["bp1"], "the cursor stays on the date until its state config decides"


def test_a_stalled_leftover_date_is_recorded_on_the_batch_proc(submitted, leftovers_on):
    db = frame_db_of(23)
    es = FakeEs()
    proc = inflight_p(20, db, submitted_at=NOW - timedelta(minutes=300))

    run_once(es, {**make_proc(frame_states={str(FRAME): 20}), "forward_inflight": proc.forward_inflight}, frame_db=db)

    assert "in flight for 300 minutes" in es.docs["bp1"]["stalled_frames"][str(FRAME)]


def test_a_dry_run_hands_nothing_over_and_writes_nothing(submitted, leftovers_on):
    db = frame_db_of(23)
    es = FakeEs()
    es.publish_through(FRAME, 20)

    run_once(es, make_proc(frame_states={str(FRAME): 20}), args=types.SimpleNamespace(dry_run=True), frame_db=db)

    assert submitted == [] and es.docs == {}


def test_a_frame_with_no_whole_k_set_finishes_the_batch_proc_without_any_job(submitted, leftovers_on):
    db = frame_db_of(K - 1)
    es = FakeEs()

    run_once(es, make_proc(), frame_db=db)

    assert submitted == []
    assert es.docs["bp1"]["enabled"] is False and es.docs["bp1"]["progress_percentage"] == 100

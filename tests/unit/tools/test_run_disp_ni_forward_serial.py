"""The forward driver of the DISP-NI smoke test ingests a frame's real dates and waits for each to be decided.

A date is decided when its state config fires, is superseded, or has a window that stopped filling; a date that
saves a compressed GSLC also waits for it, because the dates after it use it. The cluster, GRQ and the clock are
faked here, so the waits take no time.
"""

import json
import sys
import types
from unittest.mock import MagicMock

import pytest

# The historical script the driver takes its helpers from reaches the HySDS/PCM ES connection at module scope
for _cluster_module in ("hysds", "hysds.celery", "hysds_commons", "hysds_commons.elasticsearch_utils",
                        "pcm_commons", "pcm_commons.query", "pcm_commons.query.ancillary_utility"):
    sys.modules.setdefault(_cluster_module, MagicMock())

import tools.run_disp_ni_forward_serial as forward  # noqa: E402

K, M = 5, 3
FRAME = 26410


class Clock:
    """A clock the fake sleep advances."""

    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class FakeEs:
    def __init__(self):
        self.state_configs = {}      # YYYYMMDD -> metadata
        self.compressed = set()      # last dates of the published compressed GSLCs
        self.procs = []
        self.polls = 0

    def query(self, index=None, body=None):
        if index == forward.COMPRESSED_GSLC_INDEX:
            date = body["query"]["bool"]["must"][1]["range"]["metadata.last_date_time"]["gte"][:10].replace("-", "")
            return [{"_id": "c"}] if date in self.compressed else []
        if index == forward.BATCH_PROC_INDEX:
            return [{"_source": proc} for proc in self.procs]
        self.polls += 1
        wanted = {key: value for clause in body["query"]["bool"]["must"] for key, value in clause["term"].items()}
        meta = self.state_configs.get(str(wanted["metadata.sensing_date"]))
        if meta is None or (wanted["metadata.k"], wanted["metadata.m"]) != (meta["k"], meta["m"]):
            return []
        return [{"_source": {"metadata": meta}}]


def config(date, **overrides):
    meta = {"k": K, "m": M, "sensing_date": date, "is_complete": True, "compressed_gslc_final": True,
            "save_compressed_slc": False, "dates_complete": K, "dates_expected": K, "completeness_reason": "ready"}
    meta.update(overrides)
    return meta


def decide(es, date, clock, timeout=3600, settle=1800):
    return forward.wait_for_disposition(es, K, M, FRAME, date, timeout_s=timeout, poll_s=30, settle_s=settle,
                                        sleep=clock.sleep, clock=clock)


def test_a_step_is_queried_from_the_start_of_its_first_day_to_the_end_of_its_last():
    assert forward.step_window(["20260310"]) == ("2026-03-10T00:00:00Z", "2026-03-10T23:59:59Z")
    assert forward.step_window(["20260322", "20260310", "20260315"]) == ("2026-03-10T00:00:00Z", "2026-03-22T23:59:59Z")


def test_the_driver_runs_only_its_own_steps_of_the_phase():
    plan = {"frames": {"26410": {"steps": [
        {"who": "driver", "dates": ["a"], "phase": "during_walk"},
        {"who": "walker", "dates": ["b"], "phase": "after_walk"},
        {"who": "driver", "dates": ["c"], "phase": "after_walk"}]}}}

    assert [s["dates"] for s in forward.driver_steps(plan, 26410, "during_walk")] == [["a"]]
    assert [s["dates"] for s in forward.driver_steps(plan, 26410, "after_walk")] == [["c"]]


@pytest.mark.parametrize("meta, expected", [
    ({}, "fire"),
    ({"save_compressed_slc": True}, "fire-boundary"),
    ({"superseded_by": "historical_processing", "is_complete": False}, "no-fire-superseded"),
])
def test_a_date_is_decided_as_soon_as_its_state_config_fires_or_is_superseded(meta, expected):
    es, clock = FakeEs(), Clock()
    es.state_configs["20260310"] = config("20260310", **meta)

    disposition, _ = decide(es, "20260310", clock)

    assert disposition == expected
    assert clock.now == 0


def test_a_date_whose_state_config_is_not_written_yet_is_waited_for():
    es, clock = FakeEs(), Clock()
    original_query = es.query

    def query(index=None, body=None):
        result = original_query(index, body)
        if es.polls == 3:
            es.state_configs["20260310"] = config("20260310")
        return result

    es.query = query

    disposition, _ = decide(es, "20260310", clock)

    assert disposition == "fire" and clock.now == 90


def test_a_date_with_no_state_config_in_the_time_allowed_fails():
    es, clock = FakeEs(), Clock()

    disposition, meta = decide(es, "20260310", clock, timeout=600)

    assert (disposition, meta) == ("fail-no-state-config", None)
    assert clock.now >= 600


def test_a_window_that_stops_filling_is_decided_as_no_fire_once_it_settles():
    es, clock = FakeEs(), Clock()
    es.state_configs["20260310"] = config("20260310", is_complete=False, dates_complete=3,
                                          completeness_reason="K-window incomplete: 3/5 GSLCs found")

    disposition, _ = decide(es, "20260310", clock, timeout=7200, settle=1800)

    assert disposition == "no-fire-incomplete"
    assert 1800 <= clock.now < 2000


def test_a_full_window_that_is_not_ready_is_waited_for_until_the_time_is_up():
    # Complete dates, but the compressed GSLCs of an earlier group are not locked in yet
    es, clock = FakeEs(), Clock()
    es.state_configs["20260310"] = config("20260310", compressed_gslc_final=False)

    disposition, _ = decide(es, "20260310", clock, timeout=7200, settle=1800)

    assert disposition == "no-fire-incomplete"
    assert clock.now >= 7200, "a full window is not given up on while the settle time passes"


def test_a_boundary_date_waits_for_its_compressed_gslc_before_the_step_is_done(monkeypatch):
    es, clock = FakeEs(), Clock()
    es.state_configs["20260310"] = config("20260310", save_compressed_slc=True)
    args = types.SimpleNamespace(k=K, m=M, frame_id=FRAME, state_config_timeout_secs=3600, poll_secs=30,
                                 settle_secs=1800, job_timeout_secs=7200)
    original_sleep = clock.sleep

    def sleep(seconds):
        original_sleep(seconds)
        if clock.now >= 300:
            es.compressed.add("20260310")

    result = forward.wait_for_step(es, args, ["20260310"], sleep=sleep, clock=clock)

    assert result == {"20260310": "fire-boundary"}
    assert 300 <= clock.now < 400


def test_a_compressed_gslc_that_never_comes_fails_the_step():
    es, clock = FakeEs(), Clock()
    es.state_configs["20260310"] = config("20260310", save_compressed_slc=True)
    args = types.SimpleNamespace(k=K, m=M, frame_id=FRAME, state_config_timeout_secs=3600, poll_secs=30,
                                 settle_secs=1800, job_timeout_secs=600)

    result = forward.wait_for_step(es, args, ["20260310"], sleep=clock.sleep, clock=clock)

    assert result == {"20260310": "fail-no-compressed-gslc"}


def test_a_step_with_several_dates_waits_for_each_in_order():
    es, clock = FakeEs(), Clock()
    for date in ("20260310", "20260322"):
        es.state_configs[date] = config(date)
    args = types.SimpleNamespace(k=K, m=M, frame_id=FRAME, state_config_timeout_secs=3600, poll_secs=30,
                                 settle_secs=1800, job_timeout_secs=7200)

    assert forward.wait_for_step(es, args, ["20260322", "20260310"], sleep=clock.sleep, clock=clock) == \
        {"20260310": "fire", "20260322": "fire"}


def test_the_batch_proc_is_finished_when_it_has_disabled_itself():
    es = FakeEs()
    assert forward.batch_proc_finished(es, "DISP-NI Smoke") is False

    es.procs = [{"label": "DISP-NI Smoke", "enabled": True}]
    assert forward.batch_proc_finished(es, "DISP-NI Smoke") is False

    es.procs = [{"label": "DISP-NI Smoke", "enabled": False}, {"label": "Other", "enabled": True}]
    assert forward.batch_proc_finished(es, "DISP-NI Smoke") is True


def make_args(tmp_path, plan, phase):
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan))
    return types.SimpleNamespace(plan=str(path), frame_id=FRAME, phase=phase, mozart_ip="mozart", job_release="rel",
                                 queue="q", poll_secs=0, settle_secs=0, state_config_timeout_secs=0,
                                 job_timeout_secs=0, walk_timeout_secs=0)


PLAN = {"k": K, "m": M, "label": "DISP-NI Smoke", "frames": {"26410": {"steps": [
    {"who": "driver", "dates": ["20260310"], "phase": "during_walk"},
    {"who": "walker", "dates": ["20260320"], "phase": "after_walk"},
    {"who": "driver", "dates": ["20260401", "20260413"], "phase": "after_walk"}]}}}


def test_the_dates_that_arrive_during_the_walk_are_submitted_without_waiting_for_a_decision(tmp_path, monkeypatch):
    submitted = []
    monkeypatch.setattr(forward, "submit_catalog_ingest", lambda *args: submitted.append(args) or "job-1")
    es = FakeEs()

    assert forward.run(make_args(tmp_path, PLAN, "during_walk"), es) == 0

    assert submitted == [("mozart", "rel", "q", FRAME, ["20260310"])]
    assert es.polls == 0


def test_the_rest_wait_for_the_walk_to_finish_and_then_go_one_step_at_a_time(tmp_path, monkeypatch):
    submitted = []
    monkeypatch.setattr(forward, "submit_catalog_ingest", lambda *args: submitted.append(args) or "job-1")
    monkeypatch.setattr(forward.time, "sleep", lambda seconds: None)
    es = FakeEs()
    es.procs = [{"label": "DISP-NI Smoke", "enabled": False}]
    for date in ("20260401", "20260413"):
        es.state_configs[date] = config(date)

    assert forward.run(make_args(tmp_path, PLAN, "after_walk"), es) == 0

    assert submitted == [("mozart", "rel", "q", FRAME, ["20260401", "20260413"])]


def test_a_walk_that_does_not_finish_in_time_stops_the_driver(tmp_path, monkeypatch):
    monkeypatch.setattr(forward, "submit_catalog_ingest", lambda *args: pytest.fail("nothing is ingested"))
    monkeypatch.setattr(forward.time, "sleep", lambda seconds: None)
    es = FakeEs()
    es.procs = [{"label": "DISP-NI Smoke", "enabled": True}]

    assert forward.run(make_args(tmp_path, PLAN, "after_walk"), es) == 1


def test_a_date_that_gets_no_state_config_fails_the_run(tmp_path, monkeypatch):
    monkeypatch.setattr(forward, "submit_catalog_ingest", lambda *args: "job-1")
    monkeypatch.setattr(forward.time, "sleep", lambda seconds: None)
    es = FakeEs()
    es.procs = [{"label": "DISP-NI Smoke", "enabled": False}]

    assert forward.run(make_args(tmp_path, PLAN, "after_walk"), es) == 1

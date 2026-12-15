"""What the DISP-NI smoke test's inputs script writes for the historical walk and for the forward stage.

The forward stage cuts each frame of the smoke frame database to 2 whole k-sets and a tail, so that the real
GSLCs after the cut are forward dates, and scripts the order the dates are ingested in. The numbers it expects
come from the evaluator's rules (see test_disp_ni_k_cycle_evaluator.py, which checks them against the evaluator),
so these pin the frames' scripts and totals: a change to them is a change to what the smoke test asserts.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

SMOKE_DIR = Path(__file__).parents[3] / "cluster_provisioning" / "dev-e2e-pge-DISP_NI"
FRAME_IDS = ["26410", "13217", "8109", "60"]


@pytest.fixture(scope="module")
def smoke():
    spec = importlib.util.spec_from_file_location("make_smoke_inputs", SMOKE_DIR / "make_smoke_inputs.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(smoke, tmp_path, monkeypatch, capsys, frame_ids=FRAME_IDS, forward=True, k=5, m=3):
    argv = ["make_smoke_inputs.py", "--k", str(k), "--m", str(m), "--max-k-sets", "5", "--frame-ids", *frame_ids,
            "--frame-db", str(SMOKE_DIR / "disp_ni_smoke_frame_db.json"),
            "--batch-proc", str(SMOKE_DIR / "disp_ni_test_batch_proc.json"),
            "--out-batch-proc", str(tmp_path / "batch_proc.json"), "--out-datasets", str(tmp_path / "datasets.json")]
    if forward:
        argv += ["--forward", "--out-frame-db", str(tmp_path / "frame_db.json"),
                 "--out-forward-plan", str(tmp_path / "plan.json")]
    monkeypatch.setattr(sys, "argv", argv)
    smoke.main()

    def load(name):
        with open(tmp_path / name) as f:
            return json.load(f)

    return type("Out", (), {"stdout": capsys.readouterr().out, "batch_proc": load("batch_proc.json"),
                            "datasets": load("datasets.json")["datasets"],
                            "frame_db": load("frame_db.json") if forward else None,
                            "plan": load("plan.json") if forward else None})()


@pytest.fixture
def forward(smoke, tmp_path, monkeypatch, capsys):
    return run(smoke, tmp_path, monkeypatch, capsys)


def test_the_historical_walk_inputs_are_what_they_were_without_the_forward_stage(smoke, tmp_path, monkeypatch, capsys):
    out = run(smoke, tmp_path, monkeypatch, capsys, frame_ids=["26410", "13217", "8109"], forward=False)

    assert [line for line in out.stdout.splitlines() if line.startswith("k_sets")] == \
        ["k_sets 26410 5", "k_sets 13217 5", "k_sets 8109 4"]
    assert out.datasets["f26410_k_set_5"][0] == {"dataset": "L3_DISP_NI", "metadata.frame_id": 26410, "count": 24}
    assert out.batch_proc["frames"] == [26410, 13217, 8109] and (out.batch_proc["k"], out.batch_proc["m"]) == (5, 3)


def test_each_frame_is_cut_to_two_whole_k_sets_and_its_own_tail(forward):
    cut = forward.frame_db["data"]

    assert {frame: len(entry["sensing_time_list"]) for frame, entry in cut.items()} == \
        {"26410": 12, "13217": 10, "8109": 12, "60": 4}
    assert (cut["26410"]["common_mode"], cut["26410"]["common_coverage"]) == ("4005", "P")
    assert (cut["8109"]["common_mode"], cut["8109"]["common_coverage"]) == ("2005", "F")


def test_the_cut_keeps_adts_dates_and_leaves_out_the_one_frame_8109_is_meant_to_lose(forward):
    plan = forward.plan["frames"]

    assert plan["26410"]["leftovers"] == ["20260308", "20260320"] and plan["26410"]["left_out"] == []
    assert plan["13217"]["leftovers"] == [] and plan["13217"]["left_out"] == []
    # Date 12 of 8109 is between the leftover dates 11 and 13 and not in the cut: left out on purpose
    assert plan["8109"]["leftovers"] == ["20260406", "20260430"] and plan["8109"]["left_out"] == ["20260418"]
    assert "20260418" not in plan["8109"]["cbdb"]


def test_the_frame_with_fewer_than_k_dates_is_cut_to_k_minus_1_and_has_no_k_set(forward):
    plan = forward.plan["frames"]["60"]

    assert len(plan["cbdb"]) == 4 and plan["k_sets"] == 0
    assert "k_sets 60 0" in forward.stdout
    assert not [name for name in forward.datasets if name.startswith("f60_k_set")]


def test_real_dates_remain_after_each_cut(forward):
    # 26410 has 14 left of ADT's 26 after its 12, 13217 has 15 of 25 after 10, 8109 has 11 of 24 after 13, and
    # frame 60 the 4 of its 8 after the 4 kept plus one GSLC CMR has after ADT's last date
    assert {frame: len(plan["real"]) for frame, plan in forward.plan["frames"].items()} == \
        {"26410": 14, "13217": 15, "8109": 11, "60": 5}
    assert forward.plan["frames"]["60"]["real"][-1] == "20261012"


def test_the_batch_proc_ends_after_the_last_kept_date_so_the_walk_covers_every_leftover(forward):
    last = max(date for plan in forward.plan["frames"].values() for date in plan["cbdb"])

    assert forward.batch_proc["data_end_date"][:10].replace("-", "") > last
    assert forward.batch_proc["frames"] == [26410, 13217, 8109, 60]


def test_the_historical_stage_expects_two_k_sets_for_each_frame_with_a_whole_one(forward):
    datasets = forward.datasets

    assert sorted(name for name in datasets if "k_set" in name) == \
        sorted(f"f{frame}_k_set_{i}" for frame in (26410, 13217, 8109) for i in (1, 2))
    assert datasets["f26410_k_set_1"] == [{"dataset": "L3_DISP_NI", "metadata.frame_id": 26410, "count": 4},
                                          {"dataset": "L2_GSLC_COMPRESSED", "metadata.frame_id": 26410, "count": 1}]
    assert datasets["f26410_k_set_2"][0]["count"] == 9


@pytest.mark.parametrize("frame, l3, compressed", [
    ("26410", 25, 5),   # 9 historical + 16 forward jobs; compressed GSLCs on forward dates 5, 10 and 15
    ("13217", 24, 5),   # 9 + 15; forward dates 5, 11 and 10 save one each, the last two out of order
    ("8109", 22, 4),    # 9 + 13: the left-out date makes nothing; forward dates 5 and 10 save
    ("60", 1, 1),       # no historical run; the 5th new date is the first to fire, and saves the first
], ids=lambda value: str(value))
def test_the_forward_stage_expects_the_totals_the_evaluators_rules_give(forward, frame, l3, compressed):
    expected = forward.datasets[f"f{frame}_forward"]

    assert expected == [{"dataset": "L3_DISP_NI", "metadata.frame_id": int(frame), "count": l3},
                        {"dataset": "L2_GSLC_COMPRESSED", "metadata.frame_id": int(frame), "count": compressed}]
    assert forward.plan["frames"][frame]["expected_counts"] == {"L3_DISP_NI": l3, "L2_GSLC_COMPRESSED": compressed}


def steps_of(forward, frame):
    return forward.plan["frames"][frame]["steps"]


def test_frame_26410s_first_date_after_the_cut_is_ingested_while_the_walk_is_still_on_the_k_sets(forward):
    steps = steps_of(forward, "26410")
    real = forward.plan["frames"]["26410"]["real"]

    assert steps[0] == {"who": "driver", "dates": [real[0]], "phase": "during_walk"}
    # then the historical script hands over its two leftover dates, and the driver the rest, one date at a time
    assert [(s["who"], s["dates"]) for s in steps[1:3]] == [("walker", ["20260308"]), ("walker", ["20260320"])]
    assert [s["dates"] for s in steps[3:-1]] == [[date] for date in real[1:]]
    # and ends by ingesting a date of a whole k-set again
    assert steps[-1]["dates"] == [forward.plan["frames"]["26410"]["cbdb"][6]]


def test_frame_13217_is_ingested_in_catch_up_jobs_and_with_a_late_date(forward):
    steps = steps_of(forward, "13217")
    real = forward.plan["frames"]["13217"]["real"]

    assert [s["dates"] for s in steps[:2]] == [real[0:4], real[4:6]]
    assert [s["dates"] for s in steps[2:5]] == [[real[6]], [real[7]], [real[8]]]
    # the 10th date arrives after the 11th
    assert [s["dates"] for s in steps[5:7]] == [[real[10]], [real[9]]]
    assert all(s["who"] == "driver" for s in steps)


def test_frame_8109s_left_out_date_is_ingested_after_its_leftover_dates(forward):
    steps = steps_of(forward, "8109")

    assert [(s["who"], s["dates"]) for s in steps[:3]] == [
        ("walker", ["20260406"]), ("walker", ["20260430"]), ("driver", ["20260418"])]
    expected = forward.plan["frames"]["8109"]["expected"]["20260418"]
    assert expected["db_excluded"] is True and expected["fires"] is False
    assert expected["dates_complete"] == 4


def test_the_first_four_new_dates_of_the_short_frame_wait_and_the_fifth_fires_without_a_compressed_gslc(forward):
    plan = forward.plan["frames"]["60"]
    expected = plan["expected"]
    dates = plan["real"]

    assert [expected[date]["fires"] for date in dates] == [False, False, False, False, True]
    assert [expected[date]["dates_complete"] for date in dates] == [1, 2, 3, 4, 5]
    assert expected[dates[-1]]["save"] is True and expected[dates[-1]]["n_compressed"] == 0
    assert expected[dates[-1]]["n_gslc_in"] == 5


def test_a_run_that_leaves_out_the_overlapping_gslc_gets_k_minus_1_gslcs_and_the_kth_date_gets_k(forward):
    expected = forward.plan["frames"]["26410"]["expected"]
    ingested = [d for d in forward.plan["frames"]["26410"]["leftovers"] + forward.plan["frames"]["26410"]["real"]]

    # f1-f4 hold the date of the last compressed GSLC; f5 is the first window past it; f6 the second group's
    assert [expected[d]["n_gslc_in"] for d in ingested[:6]] == [4, 4, 4, 4, 5, 4]
    # f1-f4 use both historical compressed GSLCs; f6 uses group 2's and the one f5 made (m=3 keeps two)
    assert [expected[d]["n_compressed"] for d in ingested[:6]] == [2, 2, 2, 2, 2, 2]
    assert [expected[d]["save"] for d in ingested[:6]] == [False, False, False, False, True, False]


def test_a_date_of_a_whole_k_set_that_is_ingested_again_is_superseded_and_fires_nothing(forward):
    plan = forward.plan["frames"]["26410"]
    again = plan["cbdb"][6]

    assert plan["expected"][again]["superseded"] == "historical_processing"
    assert plan["expected"][again]["fires"] is False


def test_a_frame_without_a_script_is_refused(smoke, tmp_path, monkeypatch, capsys):
    with pytest.raises(SystemExit):
        run(smoke, tmp_path, monkeypatch, capsys, frame_ids=["26410", "12345"])


def test_a_frame_with_too_few_dates_for_the_cut_is_refused(smoke, tmp_path, monkeypatch, capsys):
    with pytest.raises(SystemExit):
        run(smoke, tmp_path, monkeypatch, capsys, frame_ids=["26410"], k=14)


def test_a_window_holding_two_compressed_gslcs_last_dates_drops_both_gslcs(forward):
    # A date that arrives out of order saves its compressed GSLC inside a later window, so that window holds the last
    # dates of two compressed GSLCs, and the precondition drops the GSLC on each (as DISP-S1 does)
    expected = forward.plan["frames"]["13217"]["expected"]
    both_in_window = [date for date, config in expected.items()
                      if config["fires"] and len([d for d in config["window"] if d in config["compressed_last_dates"]]) == 2]

    assert both_in_window
    assert all(expected[date]["n_gslc_in"] == 3 for date in both_in_window)

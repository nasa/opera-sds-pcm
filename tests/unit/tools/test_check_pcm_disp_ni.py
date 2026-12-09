"""check_pcm.py turns the smoke test's result files into pytest tests, so a frame's missing file must show up.

A frame with fewer dates than k has no k-sets and only forward results; a frame with k-sets still needs two of
them and its finish; a forward run needs both of a frame's forward files.
"""

import importlib.util
from pathlib import Path

import pytest

CHECK_PCM = Path(__file__).parents[3] / "cluster_provisioning" / "dev-e2e-pge-DISP_NI" / "check_pcm.py"


@pytest.fixture(scope="module")
def check_pcm():
    spec = importlib.util.spec_from_file_location("check_pcm_disp_ni", CHECK_PCM)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def walk(frame, k_sets=2):
    paths = [f"/tmp/disp_ni_hist_f{frame}_finished.txt"]
    for i in range(1, k_sets + 1):
        paths += [f"/tmp/disp_ni_hist_f{frame}_k_set_{i}.txt", f"/tmp/datasets_disp_ni_f{frame}_k_set_{i}.txt"]
    return paths


def forward(frame):
    return [f"/tmp/disp_ni_forward_f{frame}.txt", f"/tmp/datasets_disp_ni_f{frame}_forward.txt"]


@pytest.mark.parametrize("path, expected", [
    ("/tmp/disp_ni_hist_f26410_k_set_3.txt", ("26410", "k_set", 3)),
    ("/tmp/datasets_disp_ni_f26410_k_set_3.txt", ("26410", "k_set", 3)),
    ("/tmp/disp_ni_hist_f8109_finished.txt", ("8109", "finished", None)),
    ("/tmp/disp_ni_forward_f60.txt", ("60", "forward", None)),
    ("/tmp/datasets_disp_ni_f60_forward.txt", ("60", "forward", None)),
])
def test_a_result_file_is_classified_by_its_name(check_pcm, path, expected):
    assert check_pcm.classify(path) == expected


def test_a_historical_only_run_with_every_result_is_complete(check_pcm):
    assert check_pcm.gaps(walk(26410, 5) + walk(13217, 3)) == {}


def test_a_forward_run_is_complete_with_a_frame_that_has_only_forward_results(check_pcm):
    assert check_pcm.gaps(walk(26410) + forward(26410) + forward(60)) == {}


def test_no_results_at_all_is_a_gap(check_pcm):
    assert "results" in check_pcm.gaps([])


def test_a_frame_with_one_k_set_is_a_gap(check_pcm):
    assert "k_sets" in check_pcm.gaps(walk(26410, 1))


def test_a_frame_without_its_finish_is_a_gap(check_pcm):
    assert "finished" in check_pcm.gaps([p for p in walk(26410) if "finished" not in p])


def test_a_frame_with_only_one_of_its_forward_files_is_a_gap(check_pcm):
    assert check_pcm.gaps(walk(26410) + forward(26410)[:1]) == {"forward": {"26410": ["datasets"]}}
    assert check_pcm.gaps(walk(26410) + forward(26410)[1:]) == {"forward": {"26410": ["state_configs"]}}


def test_results_sort_by_frame_then_walk_then_finish_then_forward(check_pcm):
    paths = forward(26410) + walk(26410, 2) + walk(13217, 2)

    ordered = sorted(paths, key=check_pcm.sort_key)

    assert [Path(p).name for p in ordered[:3]] == ["disp_ni_hist_f13217_k_set_1.txt",
                                                    "datasets_disp_ni_f13217_k_set_1.txt",
                                                    "disp_ni_hist_f13217_k_set_2.txt"]
    assert [Path(p).name for p in ordered[-3:]] == ["disp_ni_hist_f26410_finished.txt",
                                                     "disp_ni_forward_f26410.txt",
                                                     "datasets_disp_ni_f26410_forward.txt"]

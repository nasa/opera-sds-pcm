#!/usr/bin/env python
"""Assert on the result files run_smoke_test.sh leaves, one test per frame, stage and check.

The frames and the number of k-sets are smoke test settings, so the tests are generated from the
result files the run wrote:
  /tmp/disp_ni_hist_f<frame>_k_set_<i>.txt      the frame's walk reached k-set i
  /tmp/datasets_disp_ni_f<frame>_k_set_<i>.txt  the frame's k-set i products were published
  /tmp/disp_ni_hist_f<frame>_finished.txt       the batch proc finished with every frame done

With disp_ni_smoke_forward the forward stage adds, for each frame:
  /tmp/disp_ni_forward_f<frame>.txt             each forward date's state config and job inputs are as planned
  /tmp/datasets_disp_ni_f<frame>_forward.txt    the forward products and compressed GSLCs were published

A frame with fewer dates than k has no k-sets, so it only has the forward files.
"""
import glob
import os
import re
from collections import defaultdict

import pytest

SUCCESS_RE = re.compile(r"^SUCCESS", re.MULTILINE)
ERROR_RE = re.compile(r"^ERROR", re.MULTILINE)
RESULT_RE = re.compile(r"_f(?P<frame>\d+)(?:_k_set_(?P<k_set>\d+)|_(?P<stage>finished|forward))?\.txt$")


def classify(path):
    """(frame, stage, k_set) of a result file: stage is 'k_set', 'finished' or 'forward'; k_set is None unless
    the stage is 'k_set'."""
    match = RESULT_RE.search(path)
    if match is None:
        raise ValueError(f"not a smoke test result file: {path}")
    if match.group("k_set"):
        return match.group("frame"), "k_set", int(match.group("k_set"))
    if match.group("stage"):
        return match.group("frame"), match.group("stage"), None
    return match.group("frame"), "forward", None   # disp_ni_forward_f<frame>.txt


def sort_key(path):
    frame, stage, k_set = classify(path)
    order = {"k_set": 0, "finished": 1, "forward": 2}[stage]
    return int(frame), order, k_set or 0, "datasets" in os.path.basename(path)


def gaps(paths):
    """What a run that went as planned would not be missing, as {check: what is missing}; empty when complete."""
    k_sets, finished, forward = defaultdict(set), set(), defaultdict(set)
    for path in paths:
        frame, stage, k_set = classify(path)
        if stage == "k_set":
            k_sets[frame].add(k_set)
        elif stage == "finished":
            finished.add(frame)
        else:
            forward[frame].add("datasets" if "datasets" in os.path.basename(path) else "state_configs")

    missing = {}
    if not paths:
        missing["results"] = "no result files"
    short = {frame: sorted(found) for frame, found in k_sets.items() if not found >= {1, 2}}
    if short:
        missing["k_sets"] = short
    if finished != set(k_sets):
        missing["finished"] = (sorted(finished), sorted(k_sets))
    half = {frame: sorted({"datasets", "state_configs"} - found) for frame, found in forward.items()
            if found != {"datasets", "state_configs"}}
    if half:
        missing["forward"] = half
    return missing


RESULT_FILES = sorted(glob.glob("/tmp/disp_ni_hist_f*.txt") + glob.glob("/tmp/datasets_disp_ni_f*.txt")
                      + glob.glob("/tmp/disp_ni_forward_f*.txt"), key=sort_key)


def test_the_run_left_every_result_it_should():
    # Every frame with whole k-sets has at least two of them and its finish; every frame the forward stage ran has
    # both of its forward results
    assert gaps(RESULT_FILES) == {}


# The ids are listed rather than computed by a function, which pytest would also call on the placeholder
# it uses when there are no result files at all
@pytest.mark.parametrize("check_file", RESULT_FILES,
                         ids=[path.rsplit("/", 1)[-1].removesuffix(".txt") for path in RESULT_FILES])
def test_check_succeeded(check_file):
    with open(check_file) as f:
        res = f.read()
    assert SUCCESS_RE.search(res) is not None, res
    assert ERROR_RE.search(res) is None, res

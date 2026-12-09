"""The historical stage's checker must accept what the walker leaves behind once it hands leftover dates to forward.

With DISP_NI_PROCESSING_MODE_ENABLED the walker's cursor moves past a frame's last whole k-set, onto the leftover
dates, and the frame can wait again on a compressed GSLC. Without --leftovers the checker keeps asserting the
cursor stops on the last k-set, which is what the historical-only smoke run does.
"""

import importlib.util
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

CHECKER = Path(__file__).parents[3] / "conf" / "sds" / "files" / "test" / "check_disp_ni_historical.py"
K, K_SETS, DATES = 5, 5, 26   # 5 whole k-sets and one leftover date


@pytest.fixture(scope="module")
def checker():
    # The checker only reads GRQ and the frame database on a cluster
    saved = {name: sys.modules.get(name) for name in ("opera_commons.es_connection",)}
    sys.modules["opera_commons.es_connection"] = MagicMock()
    try:
        spec = importlib.util.spec_from_file_location("check_disp_ni_historical", CHECKER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for name, original in saved.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original


FRAME = SimpleNamespace(mode="4005", coverage="F",
                        sensing_datetimes=[datetime(2026, 1, 1) + timedelta(days=12 * i) for i in range(DATES)])


def docs(count=K * K_SETS):
    return [{"acquisition_ts": FRAME.sensing_datetimes[i].isoformat(), "mode": "4005", "coverage": "F",
             "acquisition_cycle": i + 1, "m": min(i // K, 2) + 1} for i in range(count)]


def args(expect, leftovers=False, k_sets=K_SETS):
    return SimpleNamespace(frame_id=26410, k=K, m=3, k_sets=k_sets, expect=expect, label="smoke", leftovers=leftovers)


def proc(cursor, blocked=False, finished=False):
    return {"frame_states": {"26410": cursor}, "frame_blocked_since": {"26410": "2026-12-01T00:00:00Z"} if blocked else {},
            "enabled": not finished, "progress_percentage": 100 if finished else 80}


def test_without_leftovers_a_cursor_past_the_last_k_set_is_an_error(checker):
    _, errors = checker.evaluate(args("frame_done"), proc(DATES), docs(), FRAME)

    assert any("cursor" in error for error in errors)


def test_without_leftovers_a_cursor_on_the_last_k_set_is_accepted(checker):
    _, errors = checker.evaluate(args("frame_done"), proc(K * K_SETS), docs(), FRAME)

    assert errors == []


@pytest.mark.parametrize("cursor", [K * K_SETS, DATES], ids=["on-the-last-k-set", "past-it"])
def test_with_leftovers_a_frame_is_done_once_the_cursor_reaches_the_end_of_its_k_sets(checker, cursor):
    _, errors = checker.evaluate(args("frame_done", leftovers=True), proc(cursor), docs(), FRAME)

    assert errors == []


def test_with_leftovers_a_frame_is_not_done_before_its_last_k_set(checker):
    _, errors = checker.evaluate(args("frame_done", leftovers=True), proc(K * (K_SETS - 1)), docs(), FRAME)

    assert any("cursor" in error for error in errors)


def test_with_leftovers_a_frame_done_may_be_waiting_again_for_its_first_leftovers_compressed_gslc(checker):
    _, errors = checker.evaluate(args("frame_done", leftovers=True), proc(K * K_SETS, blocked=True), docs(), FRAME)

    assert errors == []


def test_without_leftovers_a_frame_done_that_is_blocked_is_an_error(checker):
    _, errors = checker.evaluate(args("frame_done"), proc(K * K_SETS, blocked=True), docs(), FRAME)

    assert any("still recorded as blocked" in error for error in errors)


def test_with_leftovers_finished_needs_the_cursor_past_the_last_leftover_date(checker):
    _, errors = checker.evaluate(args("finished", leftovers=True), proc(DATES, finished=True), docs(), FRAME)

    assert errors == []


@pytest.mark.parametrize("cursor", [K * K_SETS, DATES - 1], ids=["still-on-the-last-k-set", "one-short"])
def test_with_leftovers_finished_with_the_cursor_short_of_the_last_leftover_date_is_an_error(checker, cursor):
    _, errors = checker.evaluate(args("finished", leftovers=True), proc(cursor, finished=True), docs(), FRAME)

    assert any("cursor" in error for error in errors)


def test_with_leftovers_the_gslc_catalog_still_holds_only_the_k_sets_dates(checker):
    # Leftover dates go to forward through L2_GSLC_NI, not into gslc_catalog
    _, errors = checker.evaluate(args("frame_done", leftovers=True), proc(DATES), docs(K * K_SETS + 1), FRAME)

    assert any("gslc_catalog has 26 GSLCs" in error for error in errors)


def test_a_blocked_expectation_is_the_same_with_leftovers(checker):
    _, errors = checker.evaluate(args("blocked", leftovers=True, k_sets=2), proc(K * 2, blocked=True), docs(K * 2), FRAME)

    assert errors == []

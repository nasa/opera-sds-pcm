"""Which earlier groups' compressed GSLCs a forward state config still waits for.

A state config compresses the m-1 most recent groups' compressed GSLCs, so it must not become final while one of
them is still to be published: its job would use a stale set. The wait is projected from the date sequence, so it
does not depend on the order the dates were evaluated in. Dates are numbered 1.. below, k=5 and m=3.
"""

import pytest

from data_subscriber.gslc.disp_ni_rotation import compute_pending_boundaries

K, M = 5, 3


def d(n):
    return f"2026{(n - 1) // 28 + 1:02d}{(n - 1) % 28 + 1:02d}"


def dates(first, last):
    return [d(n) for n in range(first, last + 1)]


def pending(all_dates, historical, published, sensing_date, k=K, m=M):
    return compute_pending_boundaries(all_dates, [d(n) for n in historical], [d(n) for n in published], k, m,
                                      d(sensing_date))


def test_the_first_leftover_waits_for_the_last_historical_groups_compressed_gslc():
    # Two groups ran; group 2's compressed GSLC (date 10) is not published yet
    assert pending(dates(1, 11), historical=[5, 10], published=[5], sensing_date=11) == [d(10)]


def test_it_waits_for_every_unpublished_boundary_among_the_m_minus_1_most_recent():
    assert pending(dates(1, 11), historical=[5, 10], published=[], sensing_date=11) == [d(5), d(10)]


def test_older_boundaries_than_the_m_minus_1_most_recent_do_not_block():
    # Three groups, m-1 = 2: group 1's compressed GSLC has aged out of the state config's window
    assert pending(dates(1, 16), historical=[5, 10, 15], published=[], sensing_date=16) == [d(10), d(15)]


def test_nothing_is_pending_once_the_boundaries_are_published():
    assert pending(dates(1, 11), historical=[5, 10], published=[5, 10], sensing_date=11) == []


def test_forward_boundaries_are_projected_through_the_actual_dates():
    # Group 2 ends on 10 and is published, so forward dates 11-15 form the next group, which ends on 15
    assert pending(dates(1, 20), historical=[5, 10], published=[5, 10], sensing_date=17) == [d(15)]


def test_a_boundary_the_state_config_is_on_or_after_is_not_waited_for():
    assert pending(dates(1, 20), historical=[5, 10], published=[5, 10], sensing_date=15) == []


def test_a_forward_boundary_that_was_published_is_not_pending():
    assert pending(dates(1, 20), historical=[5, 10], published=[5, 10, 15], sensing_date=17) == []


def test_a_missed_acquisition_does_not_shift_the_projected_boundary():
    # Date 12 never came: the next group is the 5 dates after the anchor that exist, so it ends on 16
    sequence = [d(n) for n in range(1, 21) if n != 12]

    assert pending(sequence, historical=[5, 10], published=[5, 10], sensing_date=18) == [d(16)]


def test_a_frame_with_no_historical_run_waits_for_nothing():
    # The frame's first window, which needs no compressed GSLC
    assert pending(dates(5, 9), historical=[], published=[], sensing_date=9) == []


def test_a_frame_with_no_historical_run_waits_for_the_boundary_after_its_first_one():
    # The frame's first run made a compressed GSLC on date 9, its 5th date. The group after it ends on 14
    assert pending(dates(5, 20), historical=[], published=[9], sensing_date=14) == []
    assert pending(dates(5, 20), historical=[], published=[9], sensing_date=19) == [d(14)]


@pytest.mark.parametrize("m", [1, 0])
def test_with_m_1_no_compressed_gslc_is_used_so_nothing_is_waited_for(m):
    assert pending(dates(1, 11), historical=[5, 10], published=[], sensing_date=11, m=m) == []


def test_a_boundary_whose_own_state_config_has_not_been_evaluated_yet_is_still_waited_for():
    # Only the dates are known: 15 and 20 are projected, so a state config evaluated before theirs waits for both
    assert pending(dates(1, 25), historical=[5, 10], published=[5], sensing_date=23) == [d(15), d(20)]

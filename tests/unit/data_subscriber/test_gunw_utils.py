"""Selection of the GUNWs a DISP-NI k-set uses for its ionosphere correction.

The SAS needs an unbroken chain of consecutive GUNWs through every date of the k-set, or none at all:
given a chain with a gap it would not fall back to estimating the ionosphere from the GSLCs. The PGE also
takes exactly one GUNW fewer than GSLCs, so the chain needs a GUNW for each two consecutive dates. One
through a NISAR pass the k-set leaves out, e.g. a date the DISP-NI frame database excludes, is not used
either.
"""

from data_subscriber.gslc.gunw_utils import (gunw_chain, parse_gunw_granule_id,
                                             select_gunws)

FRAME = "151_A_011"


def gunw_id(reference_cycle, secondary_cycle, nisar_frame=FRAME, mode="4000_SH", crid="P05023", counter="001",
            coverage="P"):
    track, direction, frame = nisar_frame.split("_")
    return (f"NISAR_L2_PR_GUNW_{reference_cycle:03d}_{track}_{direction}_{frame}_{secondary_cycle:03d}_{mode}_"
            f"20251108T155041_20251108T155058_20251120T155041_20251120T155058_{crid}_N_{coverage}_J_{counter}")


def gunws(*pairs, **kwargs):
    return [parse_gunw_granule_id(gunw_id(reference, secondary, **kwargs)) for reference, secondary in pairs]


def cycle_pairs(chain):
    return [(g.reference_cycle, g.secondary_cycle) for g in chain]


def test_a_granule_id_is_parsed_into_its_cycles_frame_and_mode():
    gunw = parse_gunw_granule_id(
        "NISAR_L2_PR_GUNW_006_151_A_011_007_4000_SH_20251202T155042_20251202T155059_20251214T155042_"
        "20251214T155059_P05023_N_P_J_001.h5")

    assert (gunw.reference_cycle, gunw.secondary_cycle) == (6, 7)
    assert gunw.nisar_frame == FRAME
    assert gunw.mode_polarization == "4000_SH"
    assert (gunw.reference_start.isoformat(), gunw.secondary_start.isoformat()) == \
        ("2025-12-02T15:50:42", "2025-12-14T15:50:42")
    assert gunw.coverage == "P"


def test_consecutive_dates_get_n_minus_1_gunws():
    available = gunws((4, 5), (5, 6), (6, 7), (7, 8))

    assert cycle_pairs(gunw_chain(available, FRAME, [4, 5, 6], "4000_SH")) == [(4, 5), (5, 6)]


def test_a_chain_through_a_date_the_k_set_leaves_out_is_not_used():
    # 5 GUNWs for 5 dates: one more than the PGE takes
    available = gunws((4, 5), (5, 6), (6, 7), (7, 8), (8, 9))

    assert gunw_chain(available, FRAME, [4, 5, 6, 8, 9], "4000_SH") is None
    assert select_gunws(available, {FRAME: [4, 5, 6, 8, 9]}, ["4000_SH"], "P") is None


def test_a_gunw_spanning_a_missed_pass_links_the_dates_on_either_side():
    # Frame 151_A_011 has no pass on cycles 16 and 17, so NISAR paired cycle 15 with 18
    available = gunws((14, 15), (15, 18), (18, 19))

    assert cycle_pairs(gunw_chain(available, FRAME, [14, 15, 18, 19], "4000_SH")) == [(14, 15), (15, 18), (18, 19)]


def test_a_missing_link_leaves_the_k_set_without_gunws():
    available = gunws((4, 5), (6, 7))

    assert gunw_chain(available, FRAME, [4, 5, 6, 7], "4000_SH") is None


def test_a_gunw_pairing_the_dates_around_a_left_out_date_is_used_instead_of_two_through_it():
    available = gunws((4, 5), (5, 6), (6, 7), (7, 8), (6, 8))

    assert cycle_pairs(gunw_chain(available, FRAME, [4, 5, 6, 8], "4000_SH")) == [(4, 5), (5, 6), (6, 8)]


def test_a_gunw_overshooting_the_next_k_set_date_is_not_used():
    available = gunws((4, 6))

    assert gunw_chain(available, FRAME, [4, 5, 6], "4000_SH") is None


def test_a_reprocessed_gunw_replaces_the_original():
    original = parse_gunw_granule_id(gunw_id(4, 5, counter="001"))
    reprocessed = parse_gunw_granule_id(gunw_id(4, 5, counter="002"))

    assert gunw_chain([original, reprocessed], FRAME, [4, 5], "4000_SH") == [reprocessed]


def test_other_modes_and_frames_are_not_mixed_into_the_chain():
    available = gunws((4, 5)) + gunws((5, 6), mode="2000_SH") + gunws((5, 6), nisar_frame="151_A_012")

    assert gunw_chain(available, FRAME, [4, 5, 6], "4000_SH") is None


def test_the_next_preferred_mode_is_used_when_the_first_has_no_chain():
    available = gunws((4, 5)) + gunws((4, 5), (5, 6), mode="2000_SH")

    mode_polarization, chain = select_gunws(available, {FRAME: [4, 5, 6]}, ["4000_SH", "2000_SH"], "P")

    assert mode_polarization == "2000_SH"
    assert cycle_pairs(chain) == [(4, 5), (5, 6)]


def test_every_nisar_frame_of_the_disp_ni_frame_needs_a_chain_in_the_same_mode():
    available = gunws((4, 5), nisar_frame="071_D_100") + gunws((4, 5), nisar_frame="071_D_101", mode="2000_SH")
    cycles = {"071_D_100": [4, 5], "071_D_101": [4, 5]}

    assert select_gunws(available, cycles, ["4000_SH", "2000_SH"], "P") is None
    assert select_gunws(available + gunws((4, 5), nisar_frame="071_D_101"), cycles, ["4000_SH"], "P")[0] == "4000_SH"


def test_no_preferred_mode_with_a_chain_selects_nothing():
    assert select_gunws([], {FRAME: [4, 5]}, ["4000_SH"], "P") is None


def test_only_gunws_in_the_coverage_of_the_k_sets_gslcs_are_used():
    # NISAR can make a full-frame and a partial-frame GUNW of the same pair
    available = gunws((4, 5), (5, 6), coverage="P") + gunws((4, 5), (5, 6), coverage="F")

    _, full = select_gunws(available, {FRAME: [4, 5, 6]}, ["4000_SH"], "F")
    _, partial = select_gunws(available, {FRAME: [4, 5, 6]}, ["4000_SH"], "P")

    assert {g.coverage for g in full} == {"F"}
    assert {g.coverage for g in partial} == {"P"}
    assert select_gunws(gunws((4, 5), coverage="P"), {FRAME: [4, 5]}, ["4000_SH"], "F") is None


# ---------------------------------------------------------------------------------------------------------------
# The CMR lookup both historical and forward processing use, over the GSLCs a job will actually take
# ---------------------------------------------------------------------------------------------------------------

from unittest.mock import AsyncMock, patch  # noqa: E402

from data_subscriber.gslc.gslc_utils import parse_gslc_granule_id  # noqa: E402
from data_subscriber.gslc.gunw_utils import select_gunw_granules  # noqa: E402

SETTINGS = {"DISP_NI": {"GUNW_MODE_POLARIZATION_PREFERENCE": {"4005": ["4000_SH"]}}}


def gslc_of_cycle(cycle):
    day = f"2026{(cycle - 3) // 3 + 1:02d}{(cycle - 3) % 3 * 10 + 1:02d}"
    return parse_gslc_granule_id(
        f"NISAR_L2_PR_GSLC_{cycle:03d}_151_A_011_4005_DHDH_A_{day}T155041_{day}T155058_P05023_N_F_J_001")


def cmr_gunw(reference, secondary):
    granule_id = gunw_id(reference, secondary, coverage="F")
    return {"umm": {"GranuleUR": granule_id, "RelatedUrls": [
        {"URL": f"s3://asf-nisar-gunw/{granule_id}/{granule_id}.h5"},
        {"URL": f"https://nisar.asf/GUNW/{granule_id}/{granule_id}.h5"},
        {"URL": f"s3://asf-nisar-gunw/{granule_id}/{granule_id}_QA_STATS.h5"}]}}


def lookup(cycles, items, settings=SETTINGS):
    with patch("data_subscriber.gslc.gunw_utils.async_query_cmr_v2", new_callable=AsyncMock,
               return_value=items) as cmr_query:
        granules = select_gunw_granules(26410, "4005", [gslc_of_cycle(c) for c in cycles], "token", "cmr.example",
                                        settings)
    return granules, cmr_query


def chain_ids(granules):
    return [g["gunw"].granule_id for g in granules]


def test_a_window_whose_dates_are_all_consecutive_gets_a_gunw_for_each_pair():
    granules, cmr_query = lookup([4, 5, 6, 7], [cmr_gunw(a, b) for a, b in ((4, 5), (5, 6), (6, 7), (7, 8))])

    assert chain_ids(granules) == [gunw_id(4, 5, coverage="F"), gunw_id(5, 6, coverage="F"),
                                   gunw_id(6, 7, coverage="F")]
    assert all(g["s3_url"].endswith(".h5") and "QA_STATS" not in g["s3_url"] for g in granules)
    assert cmr_query.await_count == 1


def test_a_forward_window_that_drops_the_overlapping_date_gets_none_without_a_gunw_spanning_it():
    # Cycle 6 is the date the newest compressed GSLC ends on and is not in the job's GSLCs. NISAR made the
    # nearest-neighbour GUNWs only
    granules, _ = lookup([4, 5, 7, 8], [cmr_gunw(a, b) for a, b in ((4, 5), (5, 6), (6, 7), (7, 8))])

    assert granules == []


def test_a_forward_window_that_drops_the_overlapping_date_gets_gunws_if_nisar_made_one_spanning_it():
    granules, _ = lookup([4, 5, 7, 8], [cmr_gunw(a, b) for a, b in ((4, 5), (5, 7), (7, 8))])

    assert chain_ids(granules) == [gunw_id(4, 5, coverage="F"), gunw_id(5, 7, coverage="F"),
                                   gunw_id(7, 8, coverage="F")]


def test_a_mode_with_no_configured_gunws_skips_the_cmr_query():
    granules, cmr_query = lookup([4, 5], [cmr_gunw(4, 5)], settings={"DISP_NI": {}})

    assert granules == []
    cmr_query.assert_not_awaited()


def test_no_gslcs_means_no_gunws_and_no_query():
    granules, cmr_query = lookup([], [cmr_gunw(4, 5)])

    assert granules == []
    cmr_query.assert_not_awaited()

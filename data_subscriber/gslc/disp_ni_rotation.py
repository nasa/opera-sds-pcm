"""Pure helper for DISP-NI compressed-GSLC rotation bookkeeping.

Stdlib-only and side-effect-free so the logic can be unit-tested in isolation (no ES, no PCM environment).
A DISP-NI counterpart of data_subscriber/cslc/disp_s1_rotation.py.
"""


def compute_pending_boundaries(all_dates: list[str], historical_boundaries: list[str],
                               published_last_dates: list[str] | set[str], k: int, m: int,
                               sensing_date: str) -> list[str]:
    """YYYYMMDD k-boundary dates a state config at ``sensing_date`` must still wait for.

    A boundary is the last date of a group of k dates, whose job writes the compressed GSLC the later dates use.
    The state config compresses the ``m-1`` most recent of them, so it waits for any of those whose compressed GSLC is
    not published yet.

    The expected boundaries are projected from the date sequence rather than read off the boundary state configs that
    exist, so the wait does not depend on the order the dates were evaluated in (as DISP-S1's
    compute_projected_pending_boundaries). Unlike DISP-S1, the historical groups' boundaries count as expected
    even before their compressed GSLC is published, so a forward date waits for the frame's historical run instead of
    firing without the compressed GSLCs that run is about to make. DISP-S1 leaves that wait to its walker.

    Args:
        all_dates: the frame's sorted YYYYMMDD date sequence: the historical groups' dates, then the forward dates.
        historical_boundaries: the last dates of the CBDB's whole groups.
        published_last_dates: the last dates of the compressed GSLCs published for the frame.
        k: the group size.
        m: a state config compresses at most ``m-1`` compressed GSLCs.
        sensing_date: the state config's YYYYMMDD sensing date.

    Returns:
        Sorted boundary dates still to wait for. Empty when no boundary is known before ``sensing_date``, which is
        the early window of a frame with no historical run: nothing precedes the first forward run.
    """
    needed = m - 1
    if needed <= 0:
        return []

    published = {d for d in published_last_dates if d}
    expected = {d for d in historical_boundaries if d < sensing_date}
    expected |= {d for d in published if d < sensing_date}
    if not expected:
        return []

    anchor = max(expected)
    if anchor in all_dates:
        # Project forward in k-strides through the actual dates, so missed acquisitions do not shift positions
        j = all_dates.index(anchor) + k
        while j < len(all_dates) and all_dates[j] < sensing_date:
            expected.add(all_dates[j])
            j += k

    relevant = sorted(expected)[-needed:]
    return [d for d in relevant if d not in published]

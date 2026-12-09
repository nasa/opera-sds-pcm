"""Selection of the NISAR GUNWs a DISP-NI k-set can use for its ionosphere correction.

A GUNW is an interferogram between two passes of a NISAR frame. With GUNWs the SAS takes the ionosphere
phase screen from them; without, it estimates it from frequencyB of the GSLCs, which takes longer. The
SAS needs consecutive GUNWs with no gap from the k-set's first date to its last (SAS User Guide, "GUNW
Files"). The guide and the ICS also allow more than N-1 GUNWs for N dates, where the chain passes through
a pass that is not in the k-set (e.g. a date the DISP-NI frame database leaves out), but the PGE rejects
any count but N-1 (opera-sds-pge input validation).

A k-set therefore gets GUNWs only when, in one GUNW <mode>_<polarization>, there is a GUNW for each two
consecutive dates of the k-set, on every NISAR frame of the DISP-NI frame and in the coverage (full or
partial) of its GSLCs. Otherwise it gets none.
"""

import asyncio
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import PurePath

from data_subscriber.cmr import (CMR_TIME_FORMAT, COLLECTION_TO_PROVIDER_MAP, Collection, DateTimeRange,
                                 async_query_cmr_v2)
from data_subscriber.gslc.gslc_utils import GslcGranuleId, nisar_cmr_attributes
from opera_commons.logger import get_logger

logger = get_logger()

GUNW_DATASET_TYPE = "L2_GUNW_NI"
GUNW_MODE_POLARIZATION_SETTINGS_FIELD = "GUNW_MODE_POLARIZATION_PREFERENCE"

# A GUNW's CMR temporal extent runs from its reference pass to its secondary pass, so a window just
# around a set of GSLC passes finds every GUNW that starts or ends on one of them
GUNW_QUERY_MARGIN = timedelta(hours=1)

GUNW_GRANULE_REGEX = re.compile(
    r"(?P<id>NISAR_L2_(?P<processing_type>PR|UR|OD)_GUNW_(?P<reference_cycle>\d{3})_(?P<track>\d{3})_"
    r"(?P<orbit_dir>[AD])_(?P<nisar_frame>\d{3})_(?P<secondary_cycle>\d{3})_(?P<mode>\d{4})_"
    r"(?P<pol>SH|SV|DH|DV|CL|CR|QP|NA)_(?P<reference_start>\d{8}T\d{6})_(?P<reference_end>\d{8}T\d{6})_"
    r"(?P<secondary_start>\d{8}T\d{6})_(?P<secondary_end>\d{8}T\d{6})_(?P<crid>[A-Za-z0-9]{6})_"
    r"(?P<accuracy>[PMNF])_(?P<coverage>[FP])_(?P<sds_location>[JN])_(?P<counter>\d{3}))$")


@dataclass(frozen=True)
class GunwGranuleId:
    """The fields of a NISAR GUNW granule id that GUNW selection keys on."""
    granule_id: str
    reference_cycle: int
    secondary_cycle: int
    nisar_frame: str          # <track>_<A|D>_<frame>, e.g. "151_A_011"
    mode: str                 # bandwidth mode, e.g. "4000"
    polarization: str         # e.g. "SH"
    reference_start: datetime
    secondary_start: datetime
    coverage: str             # "F" (full) or "P" (partial)

    @property
    def mode_polarization(self) -> str:
        return f"{self.mode}_{self.polarization}"


def parse_gunw_granule_id(granule_id: str) -> GunwGranuleId:
    """Parse a NISAR GUNW granule id (or filename). Raises ValueError if it does not match."""

    match = GUNW_GRANULE_REGEX.match(granule_id.removesuffix(".h5"))
    if not match:
        raise ValueError(f"{granule_id} is not a NISAR GUNW granule id")

    return GunwGranuleId(
        granule_id=match.group("id"),
        reference_cycle=int(match.group("reference_cycle")),
        secondary_cycle=int(match.group("secondary_cycle")),
        nisar_frame=f'{match.group("track")}_{match.group("orbit_dir")}_{match.group("nisar_frame")}',
        mode=match.group("mode"),
        polarization=match.group("pol"),
        reference_start=datetime.strptime(match.group("reference_start"), "%Y%m%dT%H%M%S"),
        secondary_start=datetime.strptime(match.group("secondary_start"), "%Y%m%dT%H%M%S"),
        coverage=match.group("coverage"),
    )


def select_gunws(gunws: list[GunwGranuleId], cycles_by_nisar_frame: dict[str, list[int]],
                 mode_polarizations: list[str], coverage: str) -> tuple[str, list[GunwGranuleId]] | None:
    """The first preferred GUNW <mode>_<polarization> with a chain on every NISAR frame, and that chain.

    Only GUNWs of this coverage ("F" or "P", the k-set's GSLCs') are used. One <mode>_<polarization> is
    used for the whole k-set, as the PGE names its products after the first GUNW's. Returns None if no
    preferred <mode>_<polarization> has a complete chain."""

    gunws = [gunw for gunw in gunws if gunw.coverage == coverage]
    for mode_polarization in mode_polarizations:
        chains = [gunw_chain(gunws, nisar_frame, cycles, mode_polarization)
                  for nisar_frame, cycles in sorted(cycles_by_nisar_frame.items())]
        if all(chain is not None for chain in chains):
            return mode_polarization, [gunw for chain in chains for gunw in chain]

    return None


def gunw_chain(gunws: list[GunwGranuleId], nisar_frame: str, cycles: list[int],
               mode_polarization: str) -> list[GunwGranuleId] | None:
    """The GUNWs of one NISAR frame and <mode>_<polarization> pairing each two consecutive cycles, in order.

    One GUNW per pair, so N cycles get N-1 GUNWs: a chain through a cycle that is not in the list would
    have more, which the PGE rejects. Reprocessed GUNWs of the same pair are reduced to the newest one,
    which has the highest granule id. Returns None if a pair has no GUNW."""

    pairs = {}
    for gunw in gunws:
        if gunw.nisar_frame != nisar_frame or gunw.mode_polarization != mode_polarization:
            continue
        pair = (gunw.reference_cycle, gunw.secondary_cycle)
        if pair not in pairs or gunw.granule_id > pairs[pair].granule_id:
            pairs[pair] = gunw

    cycles = sorted(cycles)
    chain = []
    for pair in zip(cycles, cycles[1:]):
        if pair not in pairs:
            logger.info("No %s GUNW from cycle %d to %d on NISAR frame %s",
                        mode_polarization, *pair, nisar_frame)
            return None
        chain.append(pairs[pair])

    return chain


def gunw_granule(item: dict) -> dict | None:
    """A GUNW CMR item as {gunw, s3_url, https_url}, with the URLs of the GUNW itself and not of its
    QA_STATS.h5, which CMR lists next to it. None if the item is not a parseable GUNW with both URLs."""

    granule_id = item["umm"]["GranuleUR"]
    try:
        gunw = parse_gunw_granule_id(granule_id)
    except ValueError:
        return None

    urls = [url_item["URL"] for url_item in item["umm"].get("RelatedUrls", [])
            if PurePath(url_item["URL"]).name == f"{granule_id}.h5"]
    s3_url = next((url for url in urls if url.startswith("s3://")), None)
    https_url = next((url for url in urls if url.startswith("https://")), None)
    if s3_url is None or https_url is None:
        return None

    return {"gunw": gunw, "s3_url": s3_url, "https_url": https_url}


def select_gunw_granules(frame_id: int, mode: str, gslcs: list[GslcGranuleId], token, cmr, settings,
                         log=logger) -> list[dict]:
    """The CMR granules of the GUNWs a DISP-NI job uses for these GSLCs, or none if they have no unbroken chain of them.

    Both historical processing (a k-set's GSLCs) and forward processing (a window's GSLCs without the one that
    overlaps a compressed GSLC) select GUNWs this way. Missing GUNWs never fail the job: the SAS then estimates the
    ionosphere from the GSLCs.

    Args:
        frame_id: the DISP-NI frame.
        mode: the frame's GSLC bandwidth mode, e.g. "4005", which picks the preferred GUNW mode and polarization.
        gslcs: the job's GSLCs, all in the frame's coverage.
        token, cmr: the CMR token and hostname.
        settings: settings.yaml.
    """
    gunw_mode_polarizations = settings["DISP_NI"].get(GUNW_MODE_POLARIZATION_SETTINGS_FIELD, {}).get(mode, [])
    if not gunw_mode_polarizations:
        log.warning("No GUNW mode/polarization is configured for mode %s GSLCs, so frame %d gets no GUNWs",
                    mode, frame_id)
        return []

    if not gslcs:
        return []

    cycles_by_nisar_frame = defaultdict(list)
    for gslc in gslcs:
        cycles_by_nisar_frame[gslc.nisar_frame].append(gslc.cycle)

    coverage = gslcs[0].coverage   # the query restricted every GSLC to the frame's coverage
    timerange = DateTimeRange((min(g.sensing_start for g in gslcs) - GUNW_QUERY_MARGIN).strftime(CMR_TIME_FORMAT),
                              (max(g.sensing_start for g in gslcs) + GUNW_QUERY_MARGIN).strftime(CMR_TIME_FORMAT))
    # One CMR query per NISAR frame, as attribute filters on one query are all ANDed
    items = [item for nisar_frame in sorted(cycles_by_nisar_frame) for item in asyncio.run(async_query_cmr_v2(
        timerange=timerange, provider=COLLECTION_TO_PROVIDER_MAP[Collection.NISAR_GUNW],
        collection=Collection.NISAR_GUNW, token=token, cmr_hostname=cmr,
        attributes=nisar_cmr_attributes(nisar_frame, coverage)))]

    granules = {}
    for item in items:
        granule = gunw_granule(item)
        if granule is not None:
            granules[granule["gunw"].granule_id] = granule

    selection = select_gunws([g["gunw"] for g in granules.values()], cycles_by_nisar_frame,
                             gunw_mode_polarizations, coverage)
    if selection is None:
        log.warning("No unbroken %s GUNW chain for frame %d cycles %s, so the SAS will estimate the "
                    "ionosphere from the GSLCs", gunw_mode_polarizations, frame_id, dict(cycles_by_nisar_frame))
        return []

    gunw_mode_polarization, chain = selection
    log.info("Using %d %s GUNWs for frame %d: %s", len(chain), gunw_mode_polarization, frame_id,
             [gunw.granule_id for gunw in chain])
    return [granules[gunw.granule_id] for gunw in chain]

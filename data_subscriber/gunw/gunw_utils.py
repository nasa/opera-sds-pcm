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

# Copied from branch OPERA-2675@2edd165

import re
from dataclasses import dataclass
from datetime import datetime

from opera_commons.logger import get_logger

logger = get_logger()

GUNW_DATASET_TYPE = "L2_GUNW_NI"
GUNW_MODE_POLARIZATION_SETTINGS_FIELD = "GUNW_MODE_POLARIZATION_PREFERENCE"

GUNW_GRANULE_REGEX = re.compile(
    r"(?P<id>NISAR_L2_(?P<processing_type>PR|UR|OD)_GUNW_(?P<reference_cycle>\d{3})_(?P<track>\d{3})_"
    r"(?P<orbit_dir>[AD])_(?P<nisar_frame>\d{3})_(?P<secondary_cycle>\d{3})_(?P<mode>\d{4})_"
    r"(?P<pol>SH|SV|DH|DV|CL|CR|QP|QH|QV|QD|NA)_(?P<reference_start>\d{8}T\d{6})_(?P<reference_end>\d{8}T\d{6})_"
    r"(?P<secondary_start>\d{8}T\d{6})_(?P<secondary_end>\d{8}T\d{6})_(?P<crid>[A-Za-z0-9]{6})_"
    r"(?P<accuracy>[PMNF])_(?P<coverage>[FP])_(?P<sds_location>[JN])_(?P<counter>\d{3}))$")


@dataclass(frozen=True)
class GunwGranuleId:
    """The fields of a NISAR GUNW granule id that GUNW selection keys on."""
    granule_id: str
    processing_type: str
    reference_cycle: int
    secondary_cycle: int
    nisar_frame: str          # <track>_<A|D>_<frame>, e.g. "151_A_011"
    track_number: int
    orbit_dir: str
    frame_number: int
    mode: str                 # bandwidth mode, e.g. "4000"
    polarization: str         # e.g. "SH"
    reference_start: datetime
    reference_end: datetime
    secondary_start: datetime
    secondary_end: datetime
    coverage: str             # "F" (full) or "P" (partial)
    crid: str
    accuracy: str
    sds_location: str
    counter: int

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
        processing_type=match.group("processing_type"),
        reference_cycle=int(match.group("reference_cycle")),
        secondary_cycle=int(match.group("secondary_cycle")),
        nisar_frame=f'{match.group("track")}_{match.group("orbit_dir")}_{match.group("nisar_frame")}',
        track_number=int(match.group("track")),
        orbit_dir=match.group("orbit_dir"),
        frame_number=int(match.group("nisar_frame")),
        mode=match.group("mode"),
        polarization=match.group("pol"),
        reference_start=datetime.strptime(match.group("reference_start"), "%Y%m%dT%H%M%S"),
        reference_end=datetime.strptime(match.group("reference_end"), "%Y%m%dT%H%M%S"),
        secondary_start=datetime.strptime(match.group("secondary_start"), "%Y%m%dT%H%M%S"),
        secondary_end=datetime.strptime(match.group("secondary_end"), "%Y%m%dT%H%M%S"),
        coverage=match.group("coverage"),
        crid=match.group("crid"),
        accuracy=match.group("accuracy"),
        sds_location=match.group("sds_location"),
        counter=int(match.group("counter")),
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
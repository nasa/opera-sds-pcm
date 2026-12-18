import logging
from collections import defaultdict
from functools import cache
from operator import indexOf
from typing import TypedDict

from data_subscriber.dist_s1_utils import cached_localize_dist_burst_db_and_get_filename, cached_read_dist_burst_db

logger = logging.getLogger(__name__)

class StateConfigTD(TypedDict):
    tile_id: str
    agn: int
    aci: int
    satellite: str


dist_s1_lookup_tile_to_agns = {}

def init_lookup():
    global dist_s1_lookup_tile_to_agns
    d = process_dist_burst_db_tile_to_agn()
    dist_s1_lookup_tile_to_agns = {k: {"agns": sorted(d[k])} for k in process_dist_burst_db_tile_to_agn()}
    logger.info("Initialized dist_s1_lookup_tile_to_agns")


def is_pair_disjoint(pair: tuple[StateConfigTD, StateConfigTD], lookup):
    a, b = pair
    tile_id_a = a["tile_id"]
    agn_a = a["agn"]
    agn_b = b["agn"]
    aci_a = a["aci"]
    aci_b = b["aci"]
    satellite_a = a["satellite"]
    satellite_b = b["satellite"]

    agns = lookup[tile_id_a]["agns"]

    if agns_too_far_apart := indexOf(agns, agn_b) - indexOf(agns, agn_a) > 1:
        if adjacent_end_to_beginning := agn_a == agns[-1] and agn_b == agns[0]:
            return False
        else:
            return True
    elif agns_same := indexOf(agns, agn_b) - indexOf(agns, agn_a) == 0:  # for len(agns)==1 / same AGN
        if same_cycle := abs(aci_b - aci_a) == 0:
            if satellite_a != satellite_b :  # multiple satellite capture, ignore by treating as no-gap
                return False
            return False  # same satellite (duplicate? multiple passes in same cycle?) not a technical gap
        elif adjacent_cycles := abs(aci_b - aci_a) == 1:
            if adjacent_end_to_beginning := agn_a == agns[-1] and agn_b == agns[0]:
                return False
            return True
        return True  # non-adjacent cycles (i.e. cycle gap)
    else:  # adjacent AGN. check ACI.
        if same_cycle := aci_b == aci_a:
            return False
        else:
            if (adjacent_cycles := abs(aci_b - aci_a) == 1) and (adjacent_end_to_beginning := agn_a == agns[-1] and agn_b == agns[0]):
                return False
            # TODO chrisjrd: may need to add special case for specific tile_id and ACNs that cut across ACI boundary
            # if a.tile_id == ... and a.agn == ... and b.tile_id == ... and b.agn = ...: pass
            return True


@cache
def process_dist_burst_db_tile_to_agn():
    df = cached_read_dist_burst_db(cached_localize_dist_burst_db_and_get_filename())
    d = defaultdict(set)
    for row in df.itertuples():
        #print(row['mgrs_tile_id'], row['acq_group_id_within_mgrs_tile'])
        d[row.mgrs_tile_id].add(row.acq_group_id_within_mgrs_tile)
    return d

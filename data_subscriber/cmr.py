#!/usr/bin/env python3
import asyncio
import netrc
import re
from collections import namedtuple
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Iterable, Optional, Literal

import dateutil.parser
from opera_commons.logger import get_logger
from data_subscriber.aws_token import supply_token
from data_subscriber.gcov import gcov_granule_util as gcov
from data_subscriber.rtc import mgrs_bursts_collection_db_client as mbc_client
from more_itertools import first_true
from rtc_utils import rtc_granule_regex
from tools.ops.cmr_audit import cmr_client
from tools.ops.cmr_audit.cmr_client import async_cmr_posts

try:
    from data_subscriber.gcov_utils import load_mgrs_track_frame_db
except ImportError:
    load_mgrs_track_frame_db = None

MAX_CHARS_PER_LINE = 250000
"""The maximum number of characters per line you can display in cloudwatch logs"""

DateTimeRange = namedtuple("DateTimeRange", ["start_date", "end_date"])

class Collection(StrEnum):
    HLSL30 = "HLSL30"
    HLSS30 = "HLSS30"
    S1A_SLC = "SENTINEL-1A_SLC"
    S1B_SLC = "SENTINEL-1B_SLC"
    S1C_SLC = "SENTINEL-1C_SLC"
    S1D_SLC = "SENTINEL-1D_SLC"
    RTC_S1_V1 = "OPERA_L2_RTC-S1_V1"
    CSLC_S1_V1 = "OPERA_L2_CSLC-S1_V1"
    CSLC_S1_STATIC_V1 = "OPERA_L2_CSLC-S1-STATIC_V1"
    NISAR_GCOV = "NISAR_L2_GCOV_V1"
    NISAR_GSLC = "NISAR_L2_GSLC_V1"
    # DISP-NI reads either, as DISP_NI.GSLC_COLLECTION in settings.yaml says: provisional while NISAR's validated
    # record is short, then validated. Each entry below mirrors NISAR_GSLC's.
    NISAR_GSLC_PROVISIONAL = "NISAR_L2_GSLC_PROVISIONAL_V1"
    NISAR_GUNW = "NISAR_L2_GUNW_V1"

class Endpoint(StrEnum):
    OPS = "OPS"
    UAT = "UAT"

class Provider(StrEnum):
    LPCLOUD = "LPCLOUD"
    LPCLOUDUAT = "LPCLOUDUAT"
    ASF = "ASF"
    DATASPACE = "DATASPACE"
    ASF_SLC = "ASF-SLC"
    ASF_RTC = "ASF-RTC"
    ASF_CSLC = "ASF-CSLC"
    ASF_CSLC_STATIC = "ASF-CSLC-STATIC"
    ASF_NISAR_GCOV = "ASF-NISAR-GCOV"
    ASF_NISAR_GSLC = "ASF-NISAR-GSLC"
    GRQ = "GRQ"

class ProductType(StrEnum):
    HLS = "HLS"
    SLC = "SLC"
    RTC = "RTC"
    CSLC = "CSLC"
    CSLC_STATIC = "CSLC_STATIC"
    NISAR_GCOV = "NISAR_GCOV"
    NISAR_GSLC = "NISAR_GSLC"

class PGEProduct(StrEnum):
    DIST_1 = "DIST_S1"

CMR_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# maps a collection shortname to the appropriate provider attr in the CMR query
COLLECTION_TO_PROVIDER_MAP = {
    Collection.HLSL30: Provider.LPCLOUD.value,
    Collection.HLSS30: Provider.LPCLOUD.value,
    Collection.S1A_SLC: Provider.ASF.value,
    Collection.S1B_SLC: Provider.ASF.value,
    Collection.S1C_SLC: Provider.ASF.value,
    Collection.S1D_SLC: Provider.ASF.value,
    Collection.RTC_S1_V1: Provider.ASF.value,
    Collection.CSLC_S1_V1: Provider.ASF.value,
    Collection.CSLC_S1_STATIC_V1: Provider.ASF.value,
    Collection.NISAR_GCOV: Provider.ASF.value,
    Collection.NISAR_GSLC: Provider.ASF.value,
    Collection.NISAR_GSLC_PROVISIONAL: Provider.ASF.value,
    Collection.NISAR_GUNW: Provider.ASF.value
}

# PROVIDER_TYPE means provider and product type.
# TODO: change this to COLLECTION_TO_PROVIDER_PRODUCT_TYPE_MAP so it's less confusing w COLLECTION_TO_PROVIDER_MAP
COLLECTION_TO_PROVIDER_TYPE_MAP = {
    Collection.HLSL30: Provider.LPCLOUD.value,
    Collection.HLSS30: Provider.LPCLOUD.value,
    Collection.S1A_SLC: Provider.ASF.value,
    Collection.S1B_SLC: Provider.ASF.value,
    Collection.S1C_SLC: Provider.ASF.value,
    Collection.S1D_SLC: Provider.ASF.value,
    Collection.RTC_S1_V1: Provider.ASF_RTC.value,
    Collection.CSLC_S1_V1: Provider.ASF_CSLC.value,
    Collection.CSLC_S1_STATIC_V1: Provider.ASF_CSLC_STATIC.value,
    Collection.NISAR_GCOV: Provider.ASF_NISAR_GCOV.value,
    Collection.NISAR_GSLC: Provider.ASF_NISAR_GSLC.value,
    Collection.NISAR_GSLC_PROVISIONAL: Provider.ASF_NISAR_GSLC.value,
    # Reuses the generic Provider.ASF purely so this map resolves without a KeyError for the survey
    # subcommand -- only survey is supported for this collection (see the NotImplementedError guard
    # in daac_data_subscriber.py's run()). Provider.ASF also selects the ES catalog class in
    # supply_es_conn, not just the downloader, so this value should not be relied on outside of survey.
    Collection.NISAR_GUNW: Provider.ASF.value
}

COLLECTION_TO_PRODUCT_TYPE_MAP = {
    Collection.HLSL30: ProductType.HLS.value,
    Collection.HLSS30: ProductType.HLS.value,
    Collection.S1A_SLC: ProductType.SLC.value,
    Collection.S1B_SLC: ProductType.SLC.value,
    Collection.S1C_SLC: ProductType.SLC.value,
    Collection.S1D_SLC: ProductType.SLC.value,
    Collection.RTC_S1_V1: ProductType.RTC.value,
    Collection.CSLC_S1_V1: ProductType.CSLC.value,
    Collection.CSLC_S1_STATIC_V1: ProductType.CSLC_STATIC.value,
    Collection.NISAR_GCOV: ProductType.NISAR_GCOV.value,
    Collection.NISAR_GSLC: ProductType.NISAR_GSLC.value,
    Collection.NISAR_GSLC_PROVISIONAL: ProductType.NISAR_GSLC.value,
    # Deliberately reuses ProductType.SLC purely so this map resolves without a KeyError for the
    # survey subcommand. ProductType.SLC carries real S1-specific behavior (e.g. the IW URL filter and
    # the slc_spatial_catalog ES index in SlcCmrQuery) that does not apply to GUNW, so this value
    # should not be relied on outside of survey -- only survey is supported for this collection (see
    # the NotImplementedError guard in daac_data_subscriber.py's run()).
    Collection.NISAR_GUNW: ProductType.SLC.value
}

COLLECTION_TO_EXTENSIONS_FILTER_MAP = {
    Collection.HLSL30: ["B02.tif", "B03.tif", "B04.tif", "B05.tif", "B06.tif", "B07.tif", "Fmask.tif"],
    Collection.HLSS30: ["B02.tif", "B03.tif", "B04.tif", "B8A.tif", "B11.tif", "B12.tif", "Fmask.tif"],
    Collection.S1A_SLC: ["zip"],
    Collection.S1B_SLC: ["zip"],
    Collection.S1C_SLC: ["zip"],
    Collection.S1D_SLC: ["zip"],
    Collection.RTC_S1_V1: ["tif", "h5"],
    Collection.CSLC_S1_V1: ["h5"],
    Collection.CSLC_S1_STATIC_V1: ["h5"],
    Collection.NISAR_GCOV: ["h5"],
    Collection.NISAR_GSLC: ["h5"],
    Collection.NISAR_GSLC_PROVISIONAL: ["h5"],
    Collection.NISAR_GUNW: ["h5"],
    "DEFAULT": ["tif", "h5"]
}


# Not renaming this even though getting the token is optional to avoid breaking scripts that rely on
# this function
def get_cmr_token(endpoint, settings, get_token=True):
    cmr = settings["DAAC_ENVIRONMENTS"][endpoint]["BASE_URL"]
    edl = settings["DAAC_ENVIRONMENTS"][endpoint]["EARTHDATA_LOGIN"]
    username, _, password = netrc.netrc().authenticators(edl)
    token = supply_token(edl, username, password) if get_token else None

    return cmr, token, username, password, edl

async def async_query_cmr_v2(timerange: Optional[DateTimeRange] = None, provider: str = None, collection: str = None, bbox: str = None, token: str = None,
                             cmr_hostname: Literal["cmr.earthdata.nasa.gov", "cmr.uat.earthdata.nasa.gov"] = "cmr.earthdata.nasa.gov",
                             output_dir: Optional[str] = None, attributes: Optional[list[str]] = None):
    """
    :param timerange: The start/end timestamps for the CMR query. Clients SHOULD typically set this value. Defaults to 1900-01-01:00:00:00Z to NOW
    :param provider: query param required by CMR.
    :param collection: query param required by CMR.
    :param bbox: A bounding box CMR query param as a comma-separated string. e.g. "-180,-90,180,90"
    :param token: Specifies a user (bearer) token from EDL for use as authentication
    :param cmr_hostname: The hostname of the CMR API, whether OPS or UAT.
    :param output_dir: When set, streams results to JSONL files on disk and returns list of file paths.
    :param attributes: When set, restricts the query to granules whose additional attributes match all of these
        CMR attribute[] filters, e.g. "int,TRACK_NUMBER,151".
    """
    logger = get_logger()
    request_url = f"https://{cmr_hostname}/search/granules.umm_json"
    bounding_box = bbox

    # Assert that timerange looks like this: 2016-08-22T23:00:00Z
    if timerange is not None:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.start_date)
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.end_date)

    params = {
        "sort_key": "-start_date",
        "provider": provider,
        "ShortName[]": [collection],
        **({} if not token else {"token": token}),
        **({} if not bounding_box else {"bounding_box": bounding_box}),
        **({} if not attributes else {"attribute[]": attributes})
    }

    # derive and apply param "temporal"
    if timerange is not None:
        temporal_range = _get_temporal_range(timerange.start_date, timerange.end_date)
        logger.debug("Time Range: %s", temporal_range)
        params["temporal"] = temporal_range

    logger.info(f"Querying CMR. endpoint: %s  provider: %s", cmr_hostname, provider)
    logger.debug("request_url=%s", request_url)
    logger.debug("params=%s", params)

    if output_dir:
        paths = await _async_request_search_cmr_granules(collection, request_url, [params], convert_results=False, output_dir=output_dir)
        logger.info(f"CMR Query Complete. Results written to {len(paths)} file(s)")
        return paths
    else:
        product_granules = await _async_request_search_cmr_granules(collection, request_url, [params], convert_results=False)
        search_results_count = len(product_granules)
        logger.info(f"CMR Query Complete. Found %d granule(s)", search_results_count)
        return product_granules


async def async_query_cmr(args, token, cmr_hostname, settings, timerange = None, now: datetime = None, verbose=True) -> list:
    """DEPRECATED. Prefer cmr.async_query_cmr_v2"""
    logger = get_logger()
    request_url = f"https://{cmr_hostname}/search/granules.umm_json"
    bounding_box = args.bbox

    # Assert that timerange looks like this: 2016-08-22T23:00:00Z
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.start_date)
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.end_date)

    if args.collection in (Collection.S1A_SLC, Collection.S1B_SLC, Collection.S1C_SLC, Collection.S1D_SLC):
        bound_list = bounding_box.split(",")

        # Excludes Antarctica
        if float(bound_list[1]) < -60:
            bound_list[1] = "-60"
            bounding_box = ",".join(bound_list)

    params = {
        "sort_key": "-start_date",
        "provider": args.provider if args.provider else COLLECTION_TO_PROVIDER_MAP[args.collection],
        "ShortName[]": [args.collection],
        "token": token,
        "bounding_box": bounding_box
    }

    # TODO: Move this RTC-specific logic out of this module and into the RTC query code
    if args.native_id:
        if hasattr(args, "product") and args.product == PGEProduct.DIST_1:
            params["native-id[]"] = [args.native_id]
        elif COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.RTC:
            mgrs = mbc_client.cached_load_mgrs_burst_db(filter_land=True)
            # extract burst ID from the native-ID, and find the 1-2 relevant MGRS burst sets containing that burst ID.
            match_native_id = re.match(rtc_granule_regex, args.native_id)
            burst_id = mbc_client.product_burst_id_to_mapping_burst_id(match_native_id.group("burst_id"))
            native_ids = mbc_client.get_reduced_rtc_native_id_patterns(mgrs[mgrs["bursts"].str.contains(burst_id)])

            if not native_ids:
                logger.info(
                    f"The supplied {args.native_id=} is not associated with any land-based MGRS tile collection. Skipping."
                )
                return []

            params["options[native-id][pattern]"] = "true"
            params["native-id[]"] = native_ids
        elif COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.NISAR_GCOV:
            if load_mgrs_track_frame_db:
                db = load_mgrs_track_frame_db()
            track_number = gcov.extract_track_id(args.native_id)
            cycle_number = gcov.extract_cycle_number(args.native_id)
            orbit_direction = gcov.extract_orbit_direction(args.native_id)
            given_frame_number = gcov.extract_frame_id(args.native_id)

            logger.info(f'{track_number=}, {cycle_number=}, {orbit_direction=}')

            track_frames = list(db.track_and_frame_to_all_track_frames(track_number, given_frame_number))

            logger.info(f'Matched native ID to track+frames {track_frames}')

            # TODO: Should we use "_L2_PR_", wildcard it or use what's in the given native ID
            #  From the product spec: NISAR_IL_PT_PROD_... where:
            #    - I = Instrument: L = L-SAR & S = S-SAR
            #    - L = Level: 1, 2, or 3
            #    - PT = Processing type: PR = production, UR = urgent response, OD = science on-demand
            #    - PROD = "GCOV"
            native_ids = [
                f'NISAR_L2_PR_GCOV_{cycle_number:03d}_{track:03d}_{orbit_direction}_{frame:03d}_*'
                for track, frame in track_frames
            ]

            if not native_ids:
                raise Exception(
                    f"The supplied {args.native_id=} is not associated with any frame set"
                )

            params["options[native-id][pattern]"] = 'true'
            params["native-id[]"] = native_ids
        else:
            params["native-id[]"] = [args.native_id]

        if any(wildcard in args.native_id for wildcard in ['*', '?']):
            params["options[native-id][pattern]"] = "true"
    elif "native_id_patterns" in args and args.native_id_patterns:  # NOTE: not a formal arg, added because of coupling with RTC in this function
        params["options[native-id][pattern]"] = "true"
        params["native-id[]"] = args.native_id_patterns

    # NOTE: not a formal arg either: CMR additional attribute filters, e.g. a NISAR GSLC's track and frame
    if "cmr_attributes" in args and args.cmr_attributes:
        params["attribute[]"] = args.cmr_attributes


    # derive and apply param "temporal"
    temporal_range = _get_temporal_range(timerange.start_date, timerange.end_date)

    # TODO: Move this RTC-specific logic out of this module and into the RTC query code
    force_temporal = False
    if hasattr(args, "product") and args.product == PGEProduct.DIST_1:
        pass
    elif COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.RTC:
        if args.native_id:
            match_native_id = re.match(rtc_granule_regex, args.native_id)
            acquisition_dt = dateutil.parser.parse(match_native_id.group("acquisition_ts"))
            timerange_start_date = (acquisition_dt - timedelta(hours=1)).strftime(CMR_TIME_FORMAT)
            timerange_end_date = (acquisition_dt + timedelta(hours=1)).strftime(CMR_TIME_FORMAT)
            temporal_range = _get_temporal_range(timerange_start_date, timerange_end_date)
            force_temporal = True
    elif COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.NISAR_GCOV and args.native_id:
        acquisition_start, acquisition_end = gcov.extract_acquisition_time_range(args.native_id)

        logger.info(f'Determined time range {acquisition_start} - {acquisition_end}')

        timerange_start_date = (acquisition_start - timedelta(hours=1)).strftime(CMR_TIME_FORMAT)
        timerange_end_date = (acquisition_end + timedelta(hours=1)).strftime(CMR_TIME_FORMAT)
        temporal_range = _get_temporal_range(timerange_start_date, timerange_end_date)

        logger.info(f'{temporal_range=}')

        force_temporal = True

    logger.debug("Time Range: %s, use_temporal: %s", temporal_range, args.use_temporal)

    if args.use_temporal or force_temporal is True:
        params["temporal"] = temporal_range
    else:
        params["revision_date"] = temporal_range

        # if a temporal start-date is provided, set temporal
        if args.temporal_start_date:
            logger.debug("Using args.temporal_start_date=%s", args.temporal_start_date)
            params["temporal"] = dateutil.parser.isoparse(args.temporal_start_date).strftime(CMR_TIME_FORMAT)

    logger.info(f"Querying CMR. endpoint: %s  provider: %s", cmr_hostname, args.provider)
    if verbose:
        logger.info("request_url=%s", request_url)
        logger.info("params=%s", params)

    product_granules = await _async_request_search_cmr_granules(args.collection, request_url, [params])
    search_results_count = len(product_granules)

    logger.info(f"CMR Query Complete. Found %d granule(s)", search_results_count)

    # Default but this would never be used because we calculate dynamically below.
    # Just here incase code moves around and we want a reasonable default
    products_per_line = 1000

    if verbose:
        if search_results_count > 0:
            # Print out all the query results but limit the number of characters per line
            one_logout = f'{(product_granules[0]["granule_id"], "revision " + str(product_granules[0]["revision_id"]))}'
            chars_per_line = len(one_logout) + 6  # 6 is a fudge factor
            products_per_line = MAX_CHARS_PER_LINE // chars_per_line

            for i in range(0, search_results_count, products_per_line):
                end_range = i + products_per_line
                if end_range > search_results_count:
                    end_range = search_results_count

                logger.info('QUERY RESULTS %d to %d of %d: ', i + 1, end_range, search_results_count)

                for granule in product_granules[i:end_range]:
                    logger.info(
                        f'{(granule["granule_id"], "revision " + str(granule["revision_id"]))}'
                    )

    # Filter out granules with revision-id greater than max allowed
    least_revised_granules = []

    for granule in product_granules:
        if granule['revision_id'] <= args.max_revision:
            least_revised_granules.append(granule)
        else:
            logger.warning(
                f"Granule {granule['granule_id']} currently has revision-id of "
                f"{granule['revision_id']} which is greater than the max "
                f"{args.max_revision}. Ignoring and not storing or processing "
                f"this granule."
            )

    product_granules = least_revised_granules
    if len(product_granules) != search_results_count:
        logger.info("Filtered to %d granules after least revision check", len(product_granules))

    if args.collection in settings["SHORTNAME_FILTERS"]:
        product_granules = [granule for granule in product_granules
                            if _match_identifier(settings, args, granule)]

    if len(product_granules) != search_results_count:
        logger.info(f"Filtered to %d total granules after shortname filter check", len(product_granules))
        for i in range(0, len(product_granules), products_per_line):
            end_range = i + products_per_line
            if end_range > len(product_granules):
                end_range = len(product_granules)

            logger.info(f'FILTERED RESULTS %d to %d of %d: ', i + 1, end_range, len(product_granules))

            for granule in product_granules[i:end_range]:
                logger.info(
                    f'{(granule["granule_id"], "revision " + str(granule["revision_id"]))}'
                )

    for granule in product_granules:
        granule["filtered_urls"] = _filter_granules(granule, args)

    if COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.SLC:
        for granule in product_granules:
            granule["filtered_urls"] = _filter_slc_granules(granule)

    return product_granules


def _get_temporal_range(start: Optional[str] = None, end: Optional[str] =None) -> str:
    """
    Create a CMR timerange (str in the format "start,end") for use as "temporal" and "revision_time" CMR API query parameters.

    :param start: The start datetime to use. Default is 1900-01-01T00:00:00Z if not provided.
    :param end: The end datetime to use. Default is datetime.now() if not provided.
    """
    if not end:
        end = datetime.now().strftime(CMR_TIME_FORMAT)
    start = start if start else "1900-01-01T00:00:00Z"
    return "{},{}".format(start, end)


async def _async_request_search_cmr_granules(collection, request_url, paramss: Iterable[dict], convert_results=True, sem: Optional[asyncio.Semaphore] = None,
                                              output_dir: Optional[str] = None):
    if output_dir:
        paths = await async_cmr_posts(request_url, cmr_client.paramss_to_request_body(paramss), sem=sem, output_dir=output_dir)
        return paths
    else:
        response_jsons = await async_cmr_posts(request_url, cmr_client.paramss_to_request_body(paramss), sem=sem)
        return response_jsons_to_cmr_granules(collection, response_jsons, convert_results=convert_results)


def response_jsons_to_cmr_granules(collection, response_jsons, convert_results=True):
    """Converts CMR response JSON to a CMR response model, with select fields filtered out or otherwise modified.
    :param convert_results: perform conversion as normal. Set to False to return raw CMR response items. Defaults to True for backwards compatibility.
    """

    items = [item
             for response_json in response_jsons
             for item in response_json.get("items")]

    if not convert_results:
        return items

    collection_identifier_map = {
        Collection.HLSL30: "LANDSAT_PRODUCT_ID",
        Collection.HLSS30: "PRODUCT_URI"
    }

    granules = []
    for item in items:
        if item["umm"]["TemporalExtent"].get("RangeDateTime"):
            temporal_extent_beginning_datetime = item["umm"]["TemporalExtent"]["RangeDateTime"]["BeginningDateTime"]
        else:
            temporal_extent_beginning_datetime = item["umm"]["TemporalExtent"]["SingleDateTime"]

        # NOTE: ProviderDates.Insert provides a better timestamp than ProductionDateTime across products for calculating
        # retrieval time. Especially for SLC products.
        provider_datetime = None
        for provider_date in item["umm"].get("ProviderDates", []):
            if provider_date["Type"] == "Insert":
                provider_datetime = provider_date["Date"]
                break
        production_datetime = item["umm"].get("DataGranule").get("ProductionDateTime")
        granule = {
            "granule_id": item["umm"].get("GranuleUR"),
            "revision_id": item.get("meta").get("revision-id"),
            "provider": item.get("meta").get("provider-id"),
            "production_datetime": production_datetime,
            "provider_date": provider_datetime,
            "temporal_extent_beginning_datetime": temporal_extent_beginning_datetime,
            "revision_date": item["meta"]["revision-date"],
            "short_name": item["umm"].get("Platforms")[0].get("ShortName"),
            "bounding_box": [
                {"lat": point.get("Latitude"), "lon": point.get("Longitude")}
                for point
                in item["umm"]
                .get("SpatialExtent")
                .get("HorizontalSpatialDomain")
                .get("Geometry")
                .get("GPolygons")[0]
                .get("Boundary")
                .get("Points")
            ],
            "related_urls": [url_item.get("URL") for url_item in item["umm"].get("RelatedUrls")],
            "identifier": next(
                attr.get("Values")[0]
                for attr in item["umm"].get("AdditionalAttributes")
                if attr.get("Name") == collection_identifier_map[collection]
            ) if collection in collection_identifier_map else None,
        }
        if collection == Collection.RTC_S1_V1:
            for attr in item["umm"].get("AdditionalAttributes"):
                if attr.get("Name") == "POLARIZATION":
                    polarization = attr.get("Values")  # e.g. ["VV", "VH"]
                    granule.update({"polarization": polarization})
        granules.append(granule)

    return granules


def _filter_granules(granule, args):
    filter_extension_key = first_true(
        COLLECTION_TO_EXTENSIONS_FILTER_MAP.keys(),
        pred=lambda x: x == args.collection, default="DEFAULT"
    )

    return [
        url
        for url in granule.get("related_urls")
        for extension in COLLECTION_TO_EXTENSIONS_FILTER_MAP.get(filter_extension_key)
        if url.endswith(extension)
    ]


def _filter_slc_granules(granule):
    return [url for url in granule["related_urls"] if "IW" in url]


def _match_identifier(settings, args, granule) -> bool:
    for filter in settings["SHORTNAME_FILTERS"][args.collection]:
        if re.match(filter, granule["identifier"]):
            return True

    return False

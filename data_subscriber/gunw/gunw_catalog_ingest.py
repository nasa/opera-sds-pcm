"""
GUNW Catalog Ingest

Queries CMR for existing NISAR GUNW granules and creates metadata-only L2_GUNW_NI
datasets for each matching granule. HySDS post-processing publishes these datasets,
which then be queried for in the DSWx-NI and DISP-NI evaluator jobs for GUNW inputs.
"""


import asyncio
import json
import os
import re
from datetime import datetime, timezone
from typing import Union, Optional, Iterable, Tuple

from shapely import from_wkt, orient_polygons, to_geojson
from shapely.geometry import MultiPolygon, Polygon

from data_subscriber.cmr import Collection, get_cmr_token
from data_subscriber.gunw.gunw_utils import parse_gunw_granule_id, GUNW_GRANULE_REGEX
from opera_commons.constants import product_metadata as pm
from opera_commons.logger import get_logger
from tools.ops.cmr_audit.cmr_client import async_cmr_posts, paramss_to_request_body
from util.common_util import backoff_wrapper, convert_datetime, get_polygon_from_cmr_metadata
from util.ctx_util import JobContext
from util.datasets_json_util import DatasetsJson
from util.exec_util import exec_wrapper

logger = get_logger()


class GUNWCatalogIngest:
    """Queries CMR and create L2_GUNW_NI datasets."""

    def __init__(self, settings, dataset_pattern: re.Pattern, es_conn=None):
        self.settings = settings
        self.dataset_pattern = dataset_pattern
        self.es_conn = es_conn

    def ingest(
            self,
            start_date: str,
            end_date: str,
            use_temporal: bool,
            spatial: Optional[str] = None,
            native_id: Optional[str] = None,
    ):
        """
        Query CMR for GUNW granules and create L2_GUNW_NI datasets directories for each.

        Args:
            start_date: Start date (YYYY-MM-DDTHH:MM:SSZ).
            end_date: End date (YYYY-MM-DDTHH:MM:SSZ).
            use_temporal: Query granules by temporal(acquisition) time rather than revision time.
            spatial: Spatial constraint for granule query. Either a 4-tuple of floats
                     (min_lon, min_lat, max_lon, max_lat) or a shapely Polygon or MultiPolygon.
            native_id: NISAR GUNW granule ID to query. If provided, spatial and temporal params will be ignored
        """
        cmr_hostname, token, _, _, _ = get_cmr_token("OPS", self.settings)

        if native_id is not None and native_id != '':
            # If a native ID is provided, 1) validate it matches the GUNW file naming format and
            # b) strip spatiotemporal params
            if self.dataset_pattern.fullmatch(native_id) is None:
                raise ValueError(
                    f'Native ID parameter "{native_id}" does not match '
                    f'expected pattern "{self.dataset_pattern.pattern}"'
                )

            start_date, end_date, spatial = None, None, None

        if spatial is not None and spatial != '':
            errs = []
            valid = False

            try:
                min_lon, min_lat, max_lon, max_lat = [float(f) for f in spatial.split(',')]

                if min_lat >= max_lat:
                    errs.append(ValueError(f'Minimum latitude cannot be >= maximum latitude'))

                if min_lon >= max_lon:
                    errs.append(ValueError(f'Minimum longitude cannot be >= maximum longitude'))

                if any(not (-180 <= c <= 180) for c in {min_lon, max_lon}):
                    errs.append(ValueError(f'Longitudes must be between -180 and 180'))

                if any(not (-90 <= c <= 90) for c in {min_lat, max_lat}):
                    errs.append(ValueError(f'Latitudes must be between -90 and 90'))

                if len(errs) > 0:
                    raise ExceptionGroup('Failed to parse spatial constraint', errs)
                else:
                    spatial = (min_lon, min_lat, max_lon, max_lat)
                    valid = True
            except Exception as e:
                errs.append(ValueError(f'Could not parse {spatial} as bounding box'))
                errs[-1].__cause__ = e

            if not valid:
                try:
                    poly = from_wkt(spatial)

                    if not isinstance(poly, (Polygon, MultiPolygon)):
                        errs.append(TypeError('Spatial filter geometry must be Polygon or MultiPolygon'))
                    else:
                        spatial = poly
                        valid = True
                except Exception as e:
                    errs.append(ValueError(f'Could not parse {spatial} as polygon'))
                    errs[-1].__cause__ = e

            if not valid:
                raise ExceptionGroup('Failed to parse spatial constraint', errs)

        items = self._query_cmr(
            start_date,
            end_date,
            cmr_hostname,
            token,
            use_temporal,
            spatial,
            native_id
        )

        created = self._create_datasets(items)

        logger.info(f"Catalog ingest complete. Total datasets created: {created}")

    def _query_cmr(
            self,
            start_date: str,
            end_date: str,
            cmr_hostname: str,
            token: str,
            use_temporal: bool,
            spatial: Optional[Union[Tuple[float, float, float, float], Polygon, MultiPolygon]],
            native_id: Optional[str],
    ) -> Iterable[dict]:
        request_url = f"https://{cmr_hostname}/search/granules.umm_json"
        all_items = []
        seen_ids = set()

        params = {
            "sort_key": "start_date",
            "provider": "ASF",
            "ShortName[]": [Collection.NISAR_GUNW],
            "token": token,
        }

        if start_date is not None or end_date is not None:
            if start_date is None:
                start_date = ''
            if end_date is None:
                end_date = ''

            temporal_string = f"{start_date},{end_date}"

            if use_temporal:
                params['temporal'] = temporal_string
            else:
                params['revision_date'] = temporal_string

        if spatial is not None and spatial != '':
            if isinstance(spatial, tuple):
                min_lon, min_lat, max_lon, max_lat = spatial
                params['bounding_box'] = f'{min_lon},{min_lat},{max_lon},{max_lat}'
            elif isinstance(spatial, Polygon):
                spatial = orient_polygons(spatial, exterior_cw=False)
                params['polygon[]'] = ','.join([f'{lon},{lat}' for lon, lat in spatial.exterior.coords])
            elif isinstance(spatial, MultiPolygon):
                polygon_params = []

                for geom in spatial.geoms:
                    geom = orient_polygons(geom, exterior_cw=False)
                    polygon_params.append(','.join([f'{lon},{lat}' for lon, lat in geom.exterior.coords]))

                params['polygon[]'] = polygon_params
                params['options[polygon][or]'] = 'true'
            else:
                raise TypeError(type(spatial))

        if native_id is not None and native_id != '':
            match = self.dataset_pattern.fullmatch(native_id)

            if not match:
                raise ValueError(f'Native ID "{native_id}" does not '
                                 f'match expected pattern {self.dataset_pattern.pattern}')

            params["options[native-id][pattern]"] = 'true'
            params["native-id[]"] = native_id

        logger.info(f'Querying CMR at {request_url} with params {json.dumps(params)}')
        items = asyncio.run(self._async_query(request_url, params))

        for item in items:
            granule_ur = item.get("umm", {}).get("GranuleUR", "")

            granule_match = self.dataset_pattern.fullmatch(granule_ur)

            if not granule_match:
                logger.warning(f'Granule {granule_ur} does not match expected pattern {self.dataset_pattern.pattern}')
                continue

            if granule_ur not in seen_ids:
                seen_ids.add(granule_ur)
                all_items.append(item)

        return all_items

    @staticmethod
    async def _async_query(request_url, params):
        """Run the CMR query and return raw UMM JSON items."""
        response_jsons = await async_cmr_posts(
            request_url, paramss_to_request_body([params])
        )
        return [
            item
            for rj in response_jsons
            for item in rj.get("items", [])
        ]

    def _create_datasets(
            self,
            items: Iterable[dict],
    ) -> int:
        """Create the GUNW datasets from CMR items"""
        created = []
        skipped = 0
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        for item in items:
            granule_ur = item["umm"]["GranuleUR"]

            if not self.dataset_pattern.fullmatch(granule_ur):
                logger.error(f'GUNW granule {granule_ur} does not match pattern {self.dataset_pattern.pattern} and '
                             f'will be dropped. THIS SHOULD NOT HAPPEN!')
                continue

            # Extract S3 URLs for .h5 files
            s3_urls = [
                url_entry["URL"]
                for url_entry in item["umm"].get("RelatedUrls", [])
                if url_entry.get("URL", "").startswith("s3://")
                   and url_entry["URL"].endswith(".h5")
                   and not url_entry["URL"].endswith("_QA_STATS.h5")
            ]

            # Extract S3 URLs for .h5 files
            https_urls = [
                url_entry["URL"]
                for url_entry in item["umm"].get("RelatedUrls", [])
                if url_entry.get("URL", "").startswith("https://")
                   and url_entry["URL"].endswith(".h5")
                   and not url_entry["URL"].endswith("_QA_STATS.h5")
            ]

            # Skip if already created in this run
            if os.path.isdir(granule_ur):
                continue

            # Skip if already published in ES (handles retries and historical overlap)
            if self.es_conn is not None:
                try:
                    result = backoff_wrapper(
                        self.es_conn.es.search,
                        index="grq_*_l2_gunw_ni-*",
                        body={"query": {"term": {"_id": granule_ur}}, "size": 0},
                    )
                    if result["hits"]["total"]["value"] > 0:
                        skipped += 1
                        logger.info(f'Skipping granule {granule_ur} as it has been ingested already')
                        continue
                except Exception as e:
                    logger.warning(
                        f"GRQ check failed for {granule_ur}: {e}. Proceeding with creation. This may trigger "
                        f"an extra state config evaluation, but this should have no negative impacts.")

            # Extract temporal info
            temporal = item["umm"].get("TemporalExtent", {})
            if temporal.get("RangeDateTime"):
                start_time = temporal["RangeDateTime"]["BeginningDateTime"]
                end_time = temporal["RangeDateTime"]["EndingDateTime"]
            else:
                start_time = temporal.get("SingleDateTime", "")
                end_time = start_time

            revision = item['meta']['revision-id']
            revision_date = item['meta']['revision-date']

            polygon = get_polygon_from_cmr_metadata(item)
            polygon_geojson = json.loads(to_geojson(polygon))

            os.makedirs(granule_ur)

            try:
                parsed_gunw = parse_gunw_granule_id(granule_ur)
            except Exception as e:
                logger.error(f'Failed to parse granule {granule_ur}: {e}. Skipping.')
                continue

            # .met.json — metadata that goes into _source.metadata in ES
            metadata = {
                "track": parsed_gunw.track_number,
                "frame": parsed_gunw.frame_number,
                "track_frame": f'{parsed_gunw.track_number}_{parsed_gunw.frame_number}',  # To simplify querying
                "processing_type": parsed_gunw.processing_type,
                "polarization": parsed_gunw.polarization,
                "bandwidth_mode": parsed_gunw.mode,
                "reference_cycle": parsed_gunw.reference_cycle,
                "secondary_cycle": parsed_gunw.secondary_cycle,
                "crid": parsed_gunw.crid,
                "reference_start": convert_datetime(parsed_gunw.reference_start),
                "reference_end": convert_datetime(parsed_gunw.reference_end),
                "secondary_start": convert_datetime(parsed_gunw.secondary_start),
                "secondary_end": convert_datetime(parsed_gunw.secondary_end),
                "coverage": parsed_gunw.coverage,
                "accuracy": parsed_gunw.accuracy,
                "sds_location": parsed_gunw.sds_location,
                "counter": parsed_gunw.counter,
                "product_s3_paths": s3_urls,
                "product_https_paths": https_urls,
                "catalog_ingest": True,
                'revision_id': revision,
                'revision_date': revision_date,
            }
            met_path = os.path.join(granule_ur, f"{granule_ur}.met.json")
            with open(met_path, "w") as f:
                json.dump(metadata, f, indent=2)

            # .dataset.json — HySDS dataset descriptor
            dataset_info = {
                "version": "1",
                "creation_timestamp": convert_datetime(now),
                pm.START_TIME: start_time,
                pm.END_TIME: end_time,
                pm.LOCATION: polygon_geojson,
                "index": {
                    "suffix": "1_l2_gunw_ni-{}".format(
                        now.strftime("%Y.%m")
                    )
                },
            }
            ds_path = os.path.join(granule_ur, f"{granule_ur}.dataset.json")
            with open(ds_path, "w") as f:
                json.dump(dataset_info, f, indent=2)

            created.append((granule_ur, metadata, start_time, end_time))

        if skipped:
            logger.info(f"Skipped {skipped} datasets already in ES")

        return len(created)


@exec_wrapper
def ingest():
    """HySDS job entry point."""
    from util.conf_util import SettingsConf
    from data_subscriber import es_conn_util

    jc = JobContext("_context.json")
    job_context = jc.ctx

    # Disable no-clobber for catalog ingest. Overlappings can cause
    # the same L2_GUNW_NI product to be published by multiple catalog
    # ingest jobs — this is expected and safe since catalog ingest
    # only writes metadata.
    jc.set('_force_ingest', True)
    jc.save()

    start_date = job_context.get("start_date")
    end_date = job_context.get("end_date")
    use_temporal = job_context.get("use_temporal", False)
    native_id = job_context.get("native_id")
    spatial = job_context.get("spatial")

    if native_id == '':
        native_id = None

    if spatial == '':
        spatial = None

    ds = DatasetsJson()
    try:
        gunw_pattern = re.compile(ds.get('L2_GUNW_NI')['match_pattern'])
    except Exception as e:
        logger.warning(f'Cannot get GUNW regex, using hardcoded instead: {e}')
        gunw_pattern = GUNW_GRANULE_REGEX

    settings = SettingsConf().cfg
    es_conn = es_conn_util.get_es_connection(logger)
    ingester = GUNWCatalogIngest(settings, gunw_pattern, es_conn=es_conn)
    ingester.ingest(start_date, end_date, use_temporal, spatial, native_id)


if __name__ == "__main__":
    ingest()

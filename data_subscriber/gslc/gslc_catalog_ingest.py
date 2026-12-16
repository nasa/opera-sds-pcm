"""GSLC Catalog Ingest

Queries CMR for NISAR GSLC granules and creates metadata-only L2_GSLC_NI datasets with their DAAC S3 URLs.
HySDS post-processing publishes these datasets, and each one triggers the DISP-NI k-cycle evaluator.

Only GSLCs of frames in the DISP-NI CBDB are cataloged, and only in the frame's mode and coverage. The dates the
CBDB lists, and the ones after its end, are all cataloged: the evaluator decides what each date is for.

The job runs three ways, all through this one entry point:
  - on a timer (the catalog-ingest Lambda), asking for the GSLCs revised in the last window;
  - for a sensing-time window and optionally some frames (use_temporal), as the historical script does for a
    frame's leftover dates, and by hand to catch up on the dates between a frame's last CBDB date and the day the
    timer started;
  - for one granule (native_id).
"""

import asyncio
import json
import os
import re
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import PurePath

from shapely import to_geojson

from data_subscriber.cmr import get_cmr_token
from data_subscriber.gslc import disp_ni_constants as c
from data_subscriber.gslc.gslc_utils import (GslcGranuleId, NisarFrame, build_gslc_cmr_attributes,
                                             disp_ni_frame_id_of, gslc_collection, localize_disp_ni_frame_db,
                                             parse_gslc_granule_id)
from opera_commons.constants import product_metadata as pm
from opera_commons.logger import get_logger
from tools.ops.cmr_audit.cmr_client import async_cmr_posts, paramss_to_request_body
from util.common_util import backoff_wrapper, convert_datetime, get_polygon_from_cmr_metadata
from util.ctx_util import JobContext
from util.exec_util import exec_wrapper

logger = get_logger()

# CMR attribute that selects NISAR's production pipeline, which is the only one DISP-NI uses
PRODUCTION_PIPELINE_ATTRIBUTE = "string,PRODUCTION_PIPELINE,PR"


class GslcCatalogIngest:
    """Queries CMR and creates L2_GSLC_NI datasets."""

    def __init__(self, settings: dict, frame_db: dict[int, NisarFrame], es_conn=None):
        self.settings = settings
        self.frame_db = frame_db
        self.es_conn = es_conn

    def ingest(self, frame_ids: Iterable[int] | None, start_date: str | None, end_date: str | None,
               use_temporal: bool, native_id: str | None = None) -> int:
        """Query CMR for NISAR GSLCs and create an L2_GSLC_NI dataset for each one that is new.

        Args:
            frame_ids: DISP-NI frames to catalog. If empty or None, every frame of the CBDB.
            start_date: Start date (YYYY-MM-DDTHH:MM:SSZ).
            end_date: End date (YYYY-MM-DDTHH:MM:SSZ).
            use_temporal: Query granules by sensing time rather than by revision time.
            native_id: NISAR GSLC granule id to catalog. If provided, the dates are ignored.

        Returns:
            The number of datasets created.
        """
        frame_ids = {int(frame_id) for frame_id in frame_ids or []}
        unknown = sorted(frame_ids - set(self.frame_db))
        if unknown:
            err = RuntimeError("Frame not in DISP-NI frame DB")
            err.add_note(f"frame_ids={unknown} are not in the DISP-NI frame database, so OPERA does not process "
                         f"them for DISP-NI.")
            raise err

        if native_id:
            # Validate it is a GSLC granule id, and drop the time window
            try:
                parse_gslc_granule_id(native_id)
            except ValueError as e:
                raise ValueError(f'Native ID parameter "{native_id}" is not a NISAR GSLC granule id') from e
            start_date, end_date = None, None
        elif not start_date and not end_date:
            raise ValueError("Either a start and end date or a native_id is required")

        cmr_hostname, token, _, _, _ = get_cmr_token("OPS", self.settings)
        items = self._query_cmr(frame_ids, start_date, end_date, cmr_hostname, token, use_temporal, native_id)
        created = self._create_datasets(items, frame_ids)

        logger.info(f"Catalog ingest complete. Total datasets created: {created}")
        return created

    def _query_cmr(self, frame_ids: set[int], start_date: str | None, end_date: str | None, cmr_hostname: str,
                   token: str, use_temporal: bool, native_id: str | None) -> list[dict]:
        request_url = f"https://{cmr_hostname}/search/granules.umm_json"

        params = {
            "sort_key": "start_date",
            "provider": "ASF",
            "ShortName[]": [gslc_collection(self.settings)],
            "token": token,
        }

        if native_id:
            params["native-id[]"] = [native_id]
        else:
            temporal_string = f"{start_date or ''},{end_date or ''}"
            params["temporal" if use_temporal else "revision_date"] = temporal_string

        # One query per frame, as the attribute filters of one query are all ANDed. Without frames, one query for
        # every production GSLC, narrowed to the CBDB's frames below.
        if frame_ids and not native_id:
            paramss = [{**params, "attribute[]": build_gslc_cmr_attributes(self.frame_db[frame_id])}
                       for frame_id in sorted(frame_ids)]
        else:
            paramss = [{**params, "attribute[]": [PRODUCTION_PIPELINE_ATTRIBUTE]}]

        logger.info(f"Querying CMR at {request_url} with {len(paramss)} request(s) like "
                    f"{json.dumps({key: value for key, value in paramss[0].items() if key != 'token'})}")
        items = asyncio.run(self._async_query(request_url, paramss))

        unique = {}
        for item in items:
            unique.setdefault(item["umm"]["GranuleUR"], item)

        return list(unique.values())

    @staticmethod
    async def _async_query(request_url: str, paramss: list[dict]) -> list[dict]:
        """Run the CMR queries and return their raw UMM JSON items."""
        response_jsons = await async_cmr_posts(request_url, paramss_to_request_body(paramss))
        return [item for rj in response_jsons for item in rj.get("items", [])]

    def select_granule(self, granule_ur: str, frame_ids: set[int]) -> tuple[GslcGranuleId, int] | None:
        """The parsed granule and its DISP-NI frame if it is one to catalog, else None.

        A GSLC is cataloged when its frame is in the CBDB (and among frame_ids, if given), and it is in the
        frame's mode and coverage. Dates are not checked: the evaluator decides what each date is for."""
        try:
            gslc = parse_gslc_granule_id(granule_ur)
        except ValueError:
            logger.warning(f"Skipping {granule_ur} because it is not a NISAR GSLC granule id")
            return None

        frame_id = disp_ni_frame_id_of(gslc.track, gslc.frame_number)
        frame = self.frame_db.get(frame_id)
        if frame is None or (frame_ids and frame_id not in frame_ids):
            return None

        if gslc.mode != frame.mode or gslc.coverage != frame.coverage:
            logger.info(f"Skipping {granule_ur} because DISP-NI frame {frame_id} is processed in mode "
                        f"{frame.mode}, coverage {frame.coverage}")
            return None

        return gslc, frame_id

    def _already_cataloged(self, granule_ur: str) -> bool:
        """Whether GRQ has the granule as an L2_GSLC_NI already (a retry, or a window that overlaps another)."""
        if self.es_conn is None:
            return False

        try:
            result = backoff_wrapper(
                self.es_conn.es.search,
                index=c.GSLC_INDEX,
                body={"query": {"term": {"_id": granule_ur}}, "size": 0},
            )
            return result["hits"]["total"]["value"] > 0
        except Exception as e:
            logger.warning(f"GRQ check failed for {granule_ur}: {e}. Proceeding with creation. This may trigger an "
                           f"extra state config evaluation, but this should have no negative impacts.")
            return False

    def _create_datasets(self, items: list[dict], frame_ids: set[int]) -> int:
        """Create one L2_GSLC_NI dataset directory per new GSLC of the CMR items."""
        created = 0
        skipped = 0
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        for item in items:
            granule_ur = item["umm"]["GranuleUR"]

            selected = self.select_granule(granule_ur, frame_ids)
            if selected is None:
                continue
            gslc, frame_id = selected

            # Skip if already created in this run
            if os.path.isdir(granule_ur):
                continue

            if self._already_cataloged(granule_ur):
                skipped += 1
                logger.info(f"Skipping granule {granule_ur} as it has been ingested already")
                continue

            # The GSLC itself, not the QA_STATS.h5 that CMR lists next to it
            urls = [entry["URL"] for entry in item["umm"].get("RelatedUrls", [])
                    if PurePath(entry.get("URL", "")).name == f"{granule_ur}.h5"]
            s3_urls = [url for url in urls if url.startswith("s3://")]
            https_urls = [url for url in urls if url.startswith("https://")]

            temporal = item["umm"].get("TemporalExtent", {})
            if temporal.get("RangeDateTime"):
                start_time = temporal["RangeDateTime"]["BeginningDateTime"]
                end_time = temporal["RangeDateTime"]["EndingDateTime"]
            else:
                start_time = temporal.get("SingleDateTime", "")
                end_time = start_time

            polygon = get_polygon_from_cmr_metadata(item)
            polygon_geojson = json.loads(to_geojson(polygon))

            os.makedirs(granule_ur)

            # .met.json: the metadata that goes into _source.metadata in ES
            metadata = {
                c.FRAME_ID: frame_id,
                c.GSLC_NISAR_FRAME: gslc.nisar_frame,
                c.GSLC_TRACK: gslc.track,
                c.GSLC_FRAME: gslc.frame_number,
                c.ACQUISITION_CYCLE: gslc.cycle,
                c.GSLC_ACQUISITION_TS: gslc.sensing_start.strftime("%Y-%m-%dT%H:%M:%S"),
                c.SENSING_DATE: gslc.sensing_start.strftime("%Y%m%d"),
                c.GSLC_MODE: gslc.mode,
                c.GSLC_POLARIZATION: gslc.polarization,
                c.GSLC_COVERAGE: gslc.coverage,
                c.GSLC_CRID: gslc.crid,
                c.GSLC_PRODUCT_S3_PATHS: s3_urls,
                c.GSLC_PRODUCT_HTTPS_PATHS: https_urls,
                # The GSLC's CMR footprint, which the DEM and mask bounds of the PGE job are cut from
                c.BOUNDING_BOX: self.footprint(item),
                c.GSLC_CATALOG_INGEST: True,
                c.GSLC_REVISION_ID: item["meta"]["revision-id"],
                c.GSLC_REVISION_DATE: item["meta"]["revision-date"],
            }
            with open(os.path.join(granule_ur, f"{granule_ur}.met.json"), "w") as f:
                json.dump(metadata, f, indent=2)

            # .dataset.json: the HySDS dataset descriptor
            dataset_info = {
                "version": "1",
                "creation_timestamp": convert_datetime(now),
                pm.START_TIME: start_time,
                pm.END_TIME: end_time,
                pm.LOCATION: polygon_geojson,
                "index": {"suffix": f"1_l2_gslc_ni-{now.strftime('%Y.%m')}"},
            }
            with open(os.path.join(granule_ur, f"{granule_ur}.dataset.json"), "w") as f:
                json.dump(dataset_info, f, indent=2)

            created += 1

        if skipped:
            logger.info(f"Skipped {skipped} datasets already in ES")

        return created

    @staticmethod
    def footprint(item: dict) -> list[dict]:
        """The GSLC's CMR footprint as [{"lat", "lon"}, ...], the way gslc_query catalogs it."""
        return [{"lat": point.get("Latitude"), "lon": point.get("Longitude")}
                for point in item["umm"]["SpatialExtent"]["HorizontalSpatialDomain"]["Geometry"]["GPolygons"][0]
                ["Boundary"]["Points"]]


def parse_frame_ids(frame_ids) -> list[int]:
    """Frame ids from the job parameter: a comma-separated string, a list, or empty."""
    if not frame_ids:
        return []
    if isinstance(frame_ids, str):
        frame_ids = re.split(r"[,\s]+", frame_ids.strip())
    return [int(frame_id) for frame_id in frame_ids if str(frame_id).strip()]


@exec_wrapper
def ingest():
    """HySDS job entry point."""
    from util.conf_util import SettingsConf
    from data_subscriber import es_conn_util

    jc = JobContext("_context.json")
    job_context = jc.ctx

    # Disable no-clobber for catalog ingest, as GCOV does: it only writes metadata, so a granule that two ingest
    # jobs with overlapping windows both publish is expected and safe.
    jc.set("_force_ingest", True)
    jc.save()

    start_date = job_context.get("start_date")
    end_date = job_context.get("end_date")
    use_temporal = str(job_context.get("use_temporal", False)).lower() == "true"
    native_id = job_context.get("native_id") or None

    settings = SettingsConf().cfg
    es_conn = es_conn_util.get_es_connection(logger)
    ingester = GslcCatalogIngest(settings, localize_disp_ni_frame_db(), es_conn=es_conn)
    ingester.ingest(parse_frame_ids(job_context.get("frame_ids")), start_date, end_date, use_temporal, native_id)


if __name__ == "__main__":
    ingest()

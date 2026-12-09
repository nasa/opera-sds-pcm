"""DISP-NI K-Cycle Evaluator.

Triggered by a new L2_GSLC_NI (a GSLC gslc_catalog_ingest found), by a new compressed GSLC, or by an on-demand
re-evaluation from an existing state config. Uses a sliding window of the k most recent dates ending with the new
one (not fixed groups) to decide whether the forward DISP-NI job is ready.

Creates a state config (disp_ni-kcycle-state-config) holding the window's GSLC paths, the compressed GSLCs and GUNWs
the job uses, and what the job should do (save_compressed_slc), so the job needs only the state config.

The state config is ALWAYS published (even when incomplete) so progress is visible in GRQ. When it is complete and
final, trigger-SCIFLO_L3_DISP_NI starts the forward job.

A trimmed port of DISP-S1's k-cycle evaluator (data_subscriber/cslc/disp_s1_k_cycle_evaluator.py): a DISP-NI date is
one GSLC, so there is no per-date state config (no burst completeness), and no static layers, ionosphere files or
phase labels. The CBDB has no labels either, so the dates the historical run owns are counted (k at a time from the
frame's first CBDB date) instead of read.
"""

from data_subscriber import es_conn_util
from data_subscriber.cmr import get_cmr_token
from data_subscriber.cslc_utils import batch_proc_covers_k_set, expand_batch_proc_frames
from data_subscriber.gslc import disp_ni_constants as c
from data_subscriber.gslc.disp_ni_rotation import compute_pending_boundaries
from data_subscriber.gslc.disp_ni_state_config import (create_state_config, find_state_config,
                                                       make_state_config_id, query_non_final_state_configs)
from data_subscriber.gslc.gslc_utils import (CbdbDatePhase, NisarFrame, cbdb_date_phase,
                                             disp_ni_cbdb_exclusion_enabled, disp_ni_processing_mode_enabled,
                                             drop_gslcs_overlapping_compressed, gslc_frequency_polarization,
                                             localize_disp_ni_frame_db, parse_compressed_gslc_dates,
                                             parse_gslc_granule_id)
from data_subscriber.gslc.gunw_utils import select_gunw_granules
from opera_commons.logger import get_logger
from util.common_util import backoff_wrapper, create_info_message_files
from util.conf_util import SettingsConf
from util.ctx_util import JobContext
from util.exec_util import exec_wrapper

logger = get_logger()

SOURCE_FORWARD_RECORD = "l2_gslc_ni"
SOURCE_CATALOG = "gslc_catalog"


class DispNiKCycleEvaluator:
    """Evaluates k-cycle completeness for forward DISP-NI processing."""

    def __init__(self, es_conn, k=15, m=6, frame_db: dict[int, NisarFrame] | None = None):
        self.frame_db = frame_db if frame_db is not None else localize_disp_ni_frame_db()
        self.es_conn = es_conn
        self.k = k
        self.m = m
        # Read once: each read parses settings.yaml
        self._processing_mode_enabled = disp_ni_processing_mode_enabled()
        self._cbdb_exclusion_enabled = disp_ni_cbdb_exclusion_enabled()
        self._forward_records_cache = {}  # frame_id -> {sensing_date: record} of L2_GSLC_NI
        self._catalog_records_cache = {}  # frame_id -> {sensing_date: record} of gslc_catalog
        self._compressed_cache = {}  # frame_id -> [compressed GSLC dicts]
        self._cbdb_positions = {}  # frame_id -> {sensing_date: position in the CBDB list}
        self._gunw_cache = {}  # (frame_id, granule ids) -> GUNW S3 paths
        self._historical_batch_procs = None  # sources of the venue's DISP-NI historical batch procs
        self.msgs = []
        self.msg_details = ""

    def _msg(self, short, detail=""):
        """Append a terse message for Figaro and an optional detail line."""
        self.msgs.append(short)
        if detail:
            self.msg_details += detail + "\n"

    def _refresh_index(self, index):
        """Force OpenSearch to refresh an index before a read that must see recent writes.

        The default refresh_interval means a write by a sibling evaluator job may not be searchable yet. The
        cascade of a new compressed GSLC and of a late date reads state configs that sibling jobs just wrote."""
        try:
            self.es_conn.es.indices.refresh(
                index=index, ignore_unavailable=True, allow_no_indices=True, expand_wildcards="open")
        except Exception as e:
            logger.warning(f"Index refresh of {index} failed (continuing): {e}")

    def evaluate(self, input_dataset_id, metadata, dataset_type, force_publish=False):
        """Main entry point. Handles the three triggers.

        Args:
            input_dataset_id: The _id of the triggering dataset.
            metadata: The metadata dict from the triggering dataset.
            dataset_type: The dataset_type of the triggering dataset.
            force_publish: If True, bypass skip logic for on-demand re-evaluation.
        """
        frame_id = int(metadata.get(c.FRAME_ID))

        if dataset_type == c.DISP_NI_KCYCLE_STATE_CONFIG:
            # Input C: re-evaluation from an existing state config
            sensing_date = metadata.get(c.SENSING_DATE)
            logger.info(f"State config re-evaluation triggered: frame={frame_id}, sensing_date={sensing_date}")
            self._msg(f"re-eval f{frame_id} {sensing_date}",
                      f"Re-evaluation from existing state config: frame={frame_id}, sensing_date={sensing_date}")
            self._evaluate_k_cycle(frame_id, sensing_date, force_publish=force_publish, cascade=False)
        elif dataset_type == c.COMPRESSED_GSLC_DATASET_TYPE:
            # Input B: a compressed GSLC was published. Re-evaluate every state config of the frame whose
            # compressed GSLCs are not locked in yet.
            logger.info(f"Compressed GSLC {input_dataset_id} published for frame={frame_id}. "
                        f"Re-evaluating state configs with pending compressed GSLCs.")
            self._msg(f"compressed GSLC re-eval f{frame_id}",
                      f"Compressed GSLC {input_dataset_id} published for frame={frame_id}, "
                      f"re-evaluating non-final state configs")
            self._refresh_index(c.COMPRESSED_GSLC_INDEX)
            self._re_evaluate_non_final(frame_id)
        else:
            # Input A: a new GSLC
            sensing_date = metadata.get(c.SENSING_DATE)
            logger.info(f"K-cycle evaluator triggered by GSLC {input_dataset_id}: frame={frame_id}, "
                        f"sensing_date={sensing_date}, k={self.k}, m={self.m}")
            self._refresh_index(c.GSLC_INDEX)
            self._evaluate_k_cycle(frame_id, sensing_date, force_publish=force_publish, cascade=True)

        if self.msgs:
            create_info_message_files(msg=self.msgs, msg_details=self.msg_details)

    def _evaluate_k_cycle(self, frame_id, sensing_date, force_publish=False, cascade=True):
        """Evaluate k-cycle completeness for a frame at a given sensing date.

        Always re-assesses from scratch from what GRQ holds."""
        state_config_id = make_state_config_id(frame_id, sensing_date, self.k, self.m)

        existing_metadata, _ = find_state_config(self.es_conn, state_config_id)

        # Rotation lock: skip even on force_publish when the state config is already final. The cascade fan-out lets
        # a sibling job finalize it moments before this one got here, and re-running would index a possibly different
        # set of compressed GSLCs and fire a second forward job for the same date. final implies complete.
        if existing_metadata.get(c.COMPRESSED_GSLC_FINAL, False):
            logger.info(f"State config {state_config_id} already final (locked by a sibling cascade re-eval). "
                        f"Skipping to avoid a duplicate job.")
            self._msg("state config already final",
                      f"State config {state_config_id} already final, skipped to avoid duplicate trigger")
            return

        # force_publish bypasses this so a cascade re-eval can shrink compressed_gslc_pending on a state config that
        # is already complete but not yet final
        if not force_publish and existing_metadata.get(c.IS_COMPLETE, False):
            logger.info(f"State config {state_config_id} already complete. Skipping.")
            self._msg("state config already complete", f"State config {state_config_id} already complete, skipped")
            return

        frame = self.frame_db.get(frame_id)
        if frame is None:
            logger.info(f"Frame {frame_id} is not in the DISP-NI frame database; skipping.")
            self._msg(f"f{frame_id} not in CBDB",
                      f"Frame {frame_id} is not in the DISP-NI frame database, so OPERA does not process it")
            return

        # TODO(OPERA-2734): a blacked-out date must not anchor a state config
        # Dates the CBDB gives to the historical run are processed by it as batches, which make their products and
        # compressed GSLCs themselves. The state config is still written, but superseded, so the trigger rule does
        # not fire a duplicate forward job racing the batch. Dates of a frame with no whole group are never
        # processed, so a stray GSLC ingest must not fire either.
        phase = self._cbdb_phase(frame_id, sensing_date)
        superseded_by = None
        if phase in (CbdbDatePhase.HISTORICAL, CbdbDatePhase.NO_RUN):
            superseded_by = c.SUPERSEDED_BY_HISTORICAL_PROCESSING
            logger.info(f"Frame {frame_id} sensing_date={sensing_date}: date is {phase} in the CBDB; "
                        f"marking state config superseded_by={superseded_by}")
            self._msg(f"f{frame_id} {sensing_date} {phase}, superseded",
                      f"Frame {frame_id} sensing_date={sensing_date} is a {phase} date; historical processing owns "
                      f"it, forward trigger suppressed")
            # A no_run date gets no product by design, so only a historical date can be lost here
            if phase is CbdbDatePhase.HISTORICAL:
                self._warn_if_no_historical_batch_proc(frame_id, sensing_date)

        db_excluded = self._is_db_excluded(frame_id, sensing_date)

        # Step 1: the k dates ending with this one
        window_entries, gslc_records = self._get_window_entries(frame_id, sensing_date)
        window_sensing_dates = [entry[c.SENSING_DATE] for entry in window_entries]
        n_found = sum(1 for entry in window_entries if entry[c.IS_COMPLETE])
        date_range = f"{window_sensing_dates[0]}..{window_sensing_dates[-1]}" if window_sensing_dates else ""
        self._msg(f"window {n_found}/{self.k} dates",
                  f"K-window: {n_found}/{self.k} dates [{date_range}] "
                  f"({sum(1 for e in window_entries if e['source'] == SOURCE_FORWARD_RECORD)} forward records, "
                  f"{sum(1 for e in window_entries if e['source'] == SOURCE_CATALOG)} catalog)")

        # TODO(OPERA-2732): flag a large time gap between window dates, and email operators
        large_gap = False

        # Step 2: the m-1 compressed GSLCs
        compressed_satisfied, compressed_ids, compressed_paths, compressed_detail = self._get_compressed_gslcs(
            frame_id, sensing_date)

        # Step 3: frequency/polarization, which the SAS processes one of per job
        frequency, polarization, channel_detail = self._get_channel(window_entries)
        if channel_detail:
            self._msg("mixed channels", f"Window of frame {frame_id} sensing_date={sensing_date}: {channel_detail}")

        # Step 4: whether this job writes the compressed GSLC the next group uses
        save_compressed = self._determine_save_compressed(frame_id, sensing_date)
        if superseded_by is not None:
            save_compressed = False
        # A compressed GSLC already ends on this date, so a forward job would emit a duplicate of it and of the
        # product. This happens, for example, when the date is re-ingested after its job ran.
        if superseded_by is None and save_compressed and self._cgslc_exists_at_boundary(frame_id, sensing_date):
            superseded_by = c.SUPERSEDED_BY_EXISTING_CGSLC
            logger.info(f"Frame {frame_id} sensing_date={sensing_date}: a compressed GSLC already exists at this "
                        f"boundary; marking state config superseded_by={superseded_by} to avoid duplicate products")
            self._msg("superseded by existing cgslc",
                      f"Compressed GSLC already at boundary {sensing_date}; trigger suppressed via superseded_by")
            save_compressed = False

        # Step 5: GUNWs, for the GSLCs the job will actually use. Without a complete chain the job gets none and the
        # SAS estimates the ionosphere from the GSLCs. Never waited for.
        window_complete = n_found == self.k and len(window_entries) == self.k and not channel_detail
        gunw_paths = []
        if window_complete and superseded_by is None:
            gunw_paths = self._get_gunw_paths(frame_id, frame, window_entries, compressed_paths)

        gslc_paths = [path for entry in window_entries if entry[c.IS_COMPLETE]
                      for path in entry[c.GSLC_PRODUCT_S3_PATHS]]
        product_paths = {
            c.GSLC_DATASET_TYPE: gslc_paths,
            c.COMPRESSED_GSLC_DATASET_TYPE: compressed_paths,
            c.GUNW_DATASET_TYPE: gunw_paths,
        }

        # Step 6: block the job until every earlier boundary's compressed GSLC is published. Without this, in a
        # bulk catch-up every state config is created within seconds, and each would freeze the compressed GSLCs
        # published so far and consume a stale rotation. The trigger rule gates on compressed_gslc_final, which
        # create_state_config derives from this list, and each new compressed GSLC re-evaluates the frame's
        # non-final state configs to shrink it.
        pending_boundaries = self._get_pending_boundaries(frame_id, sensing_date)
        if pending_boundaries:
            self._msg(f"pending compressed GSLCs {len(pending_boundaries)}",
                      f"Pending earlier-boundary compressed GSLCs: {pending_boundaries}")

        # Step 7: create the state config
        start_time = f"{sensing_date[:4]}-{sensing_date[4:6]}-{sensing_date[6:]}T00:00:00"
        latest_entry = next((entry for entry in reversed(window_entries) if entry[c.IS_COMPLETE]), None)
        _, state_config_metadata = create_state_config(
            frame_id=frame_id,
            sensing_date=sensing_date,
            k=self.k,
            m=self.m,
            window_sensing_dates=window_sensing_dates,
            window_entries=window_entries,
            product_paths=product_paths,
            frequency=frequency,
            polarization=polarization,
            compressed_gslc_satisfied=compressed_satisfied,
            compressed_gslc_ids=compressed_ids,
            bounding_box=self._bounding_box(gslc_records),
            save_compressed_slc=save_compressed,
            start_time=start_time,
            compressed_gslc_detail=compressed_detail,
            channel_detail=channel_detail,
            large_gap=large_gap,
            superseded_by=superseded_by,
            compressed_gslc_pending=pending_boundaries,
            db_excluded=db_excluded,
            acquisition_cycle=latest_entry.get(c.ACQUISITION_CYCLE) if latest_entry else None,
        )

        if state_config_metadata.get(c.IS_COMPLETE):
            self._msg("state config complete", f"State config {state_config_id}: complete, DISP-NI job will trigger")
        else:
            reason = state_config_metadata.get(c.COMPLETENESS_REASON, "unknown")
            self._msg("state config incomplete", f"State config {state_config_id}: incomplete ({reason})")

        # Step 8: a late date may complete or change later state configs that have not fired
        if cascade:
            self._re_evaluate_later_non_final(frame_id, sensing_date)

    # ------------------------------------------------------------------
    # The CBDB: which dates the historical run owns, and which it left out
    # ------------------------------------------------------------------

    def _cbdb_dates(self, frame_id) -> list[str]:
        """The frame's CBDB dates as YYYYMMDD, in order."""
        frame = self.frame_db.get(frame_id)
        return [dt.strftime("%Y%m%d") for dt in frame.sensing_datetimes] if frame is not None else []

    def _cbdb_positions_of(self, frame_id) -> dict[str, int]:
        """The frame's CBDB dates (YYYYMMDD) and their positions in its CBDB list."""
        if frame_id not in self._cbdb_positions:
            self._cbdb_positions[frame_id] = {date: i for i, date in enumerate(self._cbdb_dates(frame_id))}
        return self._cbdb_positions[frame_id]

    def _cbdb_position(self, frame_id, sensing_date) -> int | None:
        """The date's position in the frame's CBDB list, or None if the CBDB does not list it."""
        return self._cbdb_positions_of(frame_id).get(sensing_date)

    def _cbdb_phase(self, frame_id, sensing_date) -> CbdbDatePhase | None:
        """What the CBDB makes of the date: historical, forward, or no_run.

        None when it does not tell: the DISP_NI_PROCESSING_MODE_ENABLED master switch is off, or the CBDB does not
        list the date (a date after its end, or one it leaves out). An unknown phase means ordinary forward work."""
        if not self._processing_mode_enabled:
            return None

        position = self._cbdb_position(frame_id, sensing_date)
        if position is None:
            return None

        return cbdb_date_phase(self.frame_db[frame_id], position, self.k)

    def _historical_dates(self, frame_id) -> list[str]:
        """The CBDB dates of the frame's whole groups, which the historical run processes."""
        dates = self._cbdb_dates(frame_id)
        return dates[:len(dates) // self.k * self.k]

    def _sequence_cbdb_dates(self, frame_id) -> list[str]:
        """The CBDB dates that take a place in the frame's date sequence: all of them, unless the frame has no
        whole group. The dates after the last whole group are listed, so a later date's window must wait for
        them (they are handed to forward one at a time) rather than skip those not ingested yet. A frame with no
        whole group has only no_run dates, which are never ingested."""
        dates = self._cbdb_dates(frame_id)
        return dates if len(dates) >= self.k else []

    def _historical_boundaries(self, frame_id) -> list[str]:
        """The last date of each of the frame's whole groups, whose historical jobs write a compressed GSLC."""
        return self._historical_dates(frame_id)[self.k - 1::self.k]

    def _is_db_excluded(self, frame_id, sensing_date) -> bool:
        """Did the CBDB deliberately leave this acquisition out?

        True only when the CBDB does not list the date AND the date falls on or before the frame's last CBDB date.
        ADT's CBDB has no survey end date (DISP-S1's has one), so the frame's last date stands in for it. Inside
        that range absence is a judgement: the survey looked and excluded it. Past it the survey never looked, and
        the date is ordinary forward work.

        Computed from the DEPLOYED database rather than read off a state config, so a newer database that lists a
        previously absent date is honored immediately."""
        if not self._cbdb_exclusion_enabled:
            return False

        dates = self._cbdb_dates(frame_id)
        # An unknown or empty frame has no opinion to honor: fail open
        if not dates:
            return False

        return sensing_date not in self._cbdb_positions_of(frame_id) and sensing_date <= dates[-1]

    # ------------------------------------------------------------------
    # The batch procs of historical processing
    # ------------------------------------------------------------------

    def _read_historical_batch_procs(self):
        """Sources of the venue's DISP-NI historical batch procs, read once per evaluator.

        Returns None when the batch procs cannot be read."""
        if self._historical_batch_procs is None:
            try:
                hits = self.es_conn.query(
                    index=c.BATCH_PROC_INDEX,
                    body={"query": {"match_all": {}}, "size": 1000,
                          "_source": ["job_type", "frames", "data_start_date", "data_end_date"]},
                )
            except Exception as e:
                logger.warning(f"Could not read the {c.BATCH_PROC_INDEX} index: {e}")
                return None
            self._historical_batch_procs = [
                hit.get("_source", {}) for hit in (hits or [])
                if hit.get("_source", {}).get("job_type") == c.HISTORICAL_BATCH_PROC_JOB_TYPE
            ]
        return self._historical_batch_procs

    def _historical_k_set(self, frame_id, sensing_date):
        """First and last sensing datetimes of the group holding sensing_date, counted from the frame's first date."""
        frame = self.frame_db[frame_id]
        position = self._cbdb_position(frame_id, sensing_date)
        first = position // self.k * self.k
        return frame.sensing_datetimes[first], frame.sensing_datetimes[first + self.k - 1]

    def _historical_batch_proc_covers(self, frame_id, k_set):
        """Does a DISP-NI historical batch proc on this venue list frame_id with a date range that lets it
        process k_set, the (first, last) sensing datetimes of the date's group?

        Disabled batch procs count: a batch proc disables itself when it finishes, and the dates it processed are
        still covered. Returns None when the batch procs cannot be read."""
        procs = self._read_historical_batch_procs()
        if procs is None:
            return None
        return any(frame_id in expand_batch_proc_frames(proc.get("frames") or [])
                   and batch_proc_covers_k_set(proc, *k_set) for proc in procs)

    def _warn_if_no_historical_batch_proc(self, frame_id, sensing_date):
        """Say so loudly when a date is left to historical processing that no batch proc on the venue does.

        With DISP_NI_PROCESSING_MODE_ENABLED on, a date in a whole group is superseded whatever runs on the venue,
        so it gets no product unless a historical batch proc, on this venue or another, covers it. On this venue,
        that is one that lists the frame and whose data_start_date..data_end_date range holds the date's whole
        group, judged as the walk judges it."""
        k_set = self._historical_k_set(frame_id, sensing_date)
        covered = self._historical_batch_proc_covers(frame_id, k_set)
        if covered:
            return

        if covered is None:
            reason = "the batch procs could not be read to check for one"
        else:
            reason = (f"no DISP-NI historical batch proc on this venue covers it: none lists the frame with a "
                      f"data_start_date..data_end_date range holding its whole group "
                      f"({k_set[0].isoformat()} to {k_set[1].isoformat()})")
        detail = (f"Frame {frame_id} sensing_date={sensing_date} is in a whole group of the CBDB, so its forward "
                  f"trigger is suppressed for historical processing (DISP_NI_PROCESSING_MODE_ENABLED), but "
                  f"{reason}. That is expected if the frame's historical campaign runs on another venue. "
                  f"Otherwise this date gets no DISP-NI product until a historical batch proc covers it.")
        logger.warning(detail)
        self._msg(f"f{frame_id} {sensing_date} NO HISTORICAL BATCH PROC", detail)

    # ------------------------------------------------------------------
    # GSLCs: the date sequence and the k-window
    # ------------------------------------------------------------------

    def _get_forward_records(self, frame_id) -> dict[str, dict]:
        """The frame's L2_GSLC_NI datasets (what gslc_catalog_ingest published), by YYYYMMDD sensing date.

        One per date: when a date has several GSLCs (a reprocessed granule, or a pass in two polarizations) the one
        with the highest granule id is the newest, as in the historical query."""
        if frame_id in self._forward_records_cache:
            return self._forward_records_cache[frame_id]

        frame = self.frame_db[frame_id]
        hits = backoff_wrapper(
            self.es_conn.query,
            body={"query": {"term": {"metadata.frame_id": frame_id}}, "size": 10000},
            index=c.GSLC_INDEX,
        )

        records = {}
        for hit in hits or []:
            meta = hit.get("_source", hit).get("metadata", {})
            sensing_date = meta.get(c.SENSING_DATE)
            if not sensing_date:
                continue
            # The frame's mode and coverage are what the CBDB selects on
            if meta.get(c.GSLC_MODE) != frame.mode or meta.get(c.GSLC_COVERAGE) != frame.coverage:
                continue
            record = {
                c.GSLC_GRANULE_ID: hit["_id"],
                c.SENSING_DATE: sensing_date,
                c.ACQUISITION_CYCLE: meta.get(c.ACQUISITION_CYCLE),
                c.GSLC_NISAR_FRAME: meta.get(c.GSLC_NISAR_FRAME),
                c.GSLC_POLARIZATION: meta.get(c.GSLC_POLARIZATION),
                c.GSLC_MODE: meta.get(c.GSLC_MODE),
                c.GSLC_COVERAGE: meta.get(c.GSLC_COVERAGE),
                c.GSLC_PRODUCT_S3_PATHS: [path for path in meta.get(c.GSLC_PRODUCT_S3_PATHS) or []],
                c.BOUNDING_BOX: meta.get(c.BOUNDING_BOX) or [],
                "source": SOURCE_FORWARD_RECORD,
            }
            current = records.get(sensing_date)
            if current is None or record[c.GSLC_GRANULE_ID] > current[c.GSLC_GRANULE_ID]:
                records[sensing_date] = record

        self._forward_records_cache[frame_id] = records
        return records

    def _get_catalog_records(self, frame_id) -> dict[str, dict]:
        """The frame's GSLCs that historical processing cataloged in gslc_catalog, by YYYYMMDD sensing date."""
        if frame_id in self._catalog_records_cache:
            return self._catalog_records_cache[frame_id]

        try:
            hits = backoff_wrapper(
                self.es_conn.query,
                body={"query": {"term": {"frame_id": frame_id}}, "size": 10000},
                index=c.GSLC_CATALOG_INDEX,
            )
        except Exception as e:
            logger.warning(f"Error querying gslc_catalog for frame {frame_id}: {e}")
            return {}

        records = {}
        for hit in hits or []:
            source = hit.get("_source", hit)
            acquisition_ts = str(source.get("acquisition_ts", ""))
            if len(acquisition_ts) < 10:
                continue
            sensing_date = acquisition_ts[:10].replace("-", "")
            record = {
                c.GSLC_GRANULE_ID: source.get("granule_id"),
                c.SENSING_DATE: sensing_date,
                c.ACQUISITION_CYCLE: source.get(c.ACQUISITION_CYCLE),
                c.GSLC_NISAR_FRAME: source.get(c.GSLC_NISAR_FRAME),
                c.GSLC_POLARIZATION: source.get(c.GSLC_POLARIZATION),
                c.GSLC_MODE: source.get(c.GSLC_MODE),
                c.GSLC_COVERAGE: source.get(c.GSLC_COVERAGE),
                c.GSLC_PRODUCT_S3_PATHS: [source["s3_url"]] if source.get("s3_url") else [],
                c.BOUNDING_BOX: source.get(c.BOUNDING_BOX) or [],
                "source": SOURCE_CATALOG,
            }
            current = records.get(sensing_date)
            if current is None or (record[c.GSLC_GRANULE_ID] or "") > (current[c.GSLC_GRANULE_ID] or ""):
                records[sensing_date] = record

        self._catalog_records_cache[frame_id] = records
        return records

    def _get_all_dates_sorted(self, frame_id) -> list[str]:
        """The frame's date sequence, the one k-window construction, the boundary projection and the
        save_compressed_slc count all count along.

        The historical part is the CBDB's dates (not those of a frame with no whole group, which are never
        ingested), then the forward dates GRQ knows (L2_GSLC_NI). The dates the CBDB lists after the last whole
        group are in it before they are ingested, so a later date waits for them. A date the CBDB left out takes no
        slot in the sequence: counted over, a boundary would land early and the compressed GSLC saved there would
        compress a window reaching back into the previous group's dates. With
        DISP_NI_PROCESSING_MODE_ENABLED off the historical part is whatever gslc_catalog holds."""
        if self._processing_mode_enabled:
            historical = set(self._sequence_cbdb_dates(frame_id))
        else:
            historical = set(self._get_catalog_records(frame_id))

        forward = {date for date in self._get_forward_records(frame_id)
                   if self._cbdb_phase(frame_id, date) is not CbdbDatePhase.NO_RUN}

        return sorted(date for date in historical | forward if not self._is_db_excluded(frame_id, date))

    def _get_window_entries(self, frame_id, sensing_date) -> tuple[list[dict], list[dict]]:
        """The k dates ending with sensing_date and the GSLC found for each.

        Returns (entries, records): one entry per window date, complete when a GSLC was found for the date, and the
        GSLC records found. A date in both gslc_catalog and the forward records takes the forward record, as
        DISP-S1's forward record wins over cslc_catalog."""
        forward = self._get_forward_records(frame_id)
        catalog = self._get_catalog_records(frame_id)

        sorted_dates = self._get_all_dates_sorted(frame_id)
        if sensing_date in sorted_dates:
            trigger_idx = sorted_dates.index(sensing_date)
            window_dates = sorted_dates[max(0, trigger_idx - (self.k - 1)):trigger_idx + 1]
        else:
            # A date the sequence leaves out (left out by the CBDB, or not known yet) never takes a window slot, so
            # the window is the k-1 dates before it and cannot be complete
            logger.warning(f"Triggering sensing_date={sensing_date} is not in the date sequence of frame={frame_id}")
            older = [date for date in sorted_dates if date < sensing_date]
            window_dates = older[-(self.k - 1):]

        entries, records = [], []
        for date in window_dates:
            record = forward.get(date) or catalog.get(date)
            if record is None or not record[c.GSLC_PRODUCT_S3_PATHS]:
                entries.append({c.SENSING_DATE: date, c.IS_COMPLETE: False, "source": None,
                                c.GSLC_PRODUCT_S3_PATHS: []})
                continue
            records.append(record)
            entries.append({
                c.SENSING_DATE: date,
                c.ACQUISITION_CYCLE: record[c.ACQUISITION_CYCLE],
                c.GSLC_GRANULE_ID: record[c.GSLC_GRANULE_ID],
                c.GSLC_NISAR_FRAME: record[c.GSLC_NISAR_FRAME],
                c.GSLC_POLARIZATION: record[c.GSLC_POLARIZATION],
                c.GSLC_MODE: record[c.GSLC_MODE],
                c.GSLC_COVERAGE: record[c.GSLC_COVERAGE],
                "source": record["source"],
                c.GSLC_PRODUCT_S3_PATHS: record[c.GSLC_PRODUCT_S3_PATHS],
                c.IS_COMPLETE: True,
            })

        logger.info(f"K-window for frame={frame_id}, sensing_date={sensing_date}: {len(entries)} dates "
                    f"({sum(1 for e in entries if e['source'] == SOURCE_FORWARD_RECORD)} forward records, "
                    f"{sum(1 for e in entries if e['source'] == SOURCE_CATALOG)} catalog)")

        return entries, records

    @staticmethod
    def _get_channel(window_entries) -> tuple[str | None, str | None, str]:
        """The (frequency, polarization) the window's GSLCs share, and why they do not, if they do not.

        The SAS processes one frequency and polarization per job, so every GSLC must map to the same one (ICS 2.6.1)."""
        channels = set()
        for entry in window_entries:
            if not entry[c.IS_COMPLETE]:
                continue
            try:
                channels.add(gslc_frequency_polarization(entry[c.GSLC_POLARIZATION]))
            except ValueError as e:
                return None, None, str(e)

        if len(channels) > 1:
            return None, None, f"mixed frequencies/polarizations {sorted(channels)}"
        if not channels:
            return None, None, ""

        frequency, polarization = channels.pop()
        return frequency, polarization, ""

    @staticmethod
    def _bounding_box(records) -> list[float]:
        """[min_lon, min_lat, max_lon, max_lat] over the GSLCs' CMR footprints, as the historical job computes it."""
        points = [point for record in records for point in record[c.BOUNDING_BOX]]
        if not points:
            logger.warning("No GSLC footprint to compute a bounding box from")
            return []
        lons = [point["lon"] for point in points]
        lats = [point["lat"] for point in points]
        return [min(lons), min(lats), max(lons), max(lats)]

    # ------------------------------------------------------------------
    # Compressed GSLCs
    # ------------------------------------------------------------------

    def _get_all_compressed_gslcs(self, frame_id) -> list[dict]:
        """The frame's published compressed GSLCs: id, last date (YYYYMMDD) and the S3 paths of the .h5 files."""
        if frame_id in self._compressed_cache:
            return self._compressed_cache[frame_id]

        hits = backoff_wrapper(
            self.es_conn.query,
            body={"query": {"term": {"metadata.frame_id": frame_id}}, "size": 1000},
            index=c.COMPRESSED_GSLC_INDEX,
        )

        compressed = []
        for hit in hits or []:
            meta = hit.get("_source", hit).get("metadata", {})
            dates = parse_compressed_gslc_dates(hit["_id"])
            if dates is not None:
                last_date = dates.last
            elif meta.get("last_date_time"):
                last_date = str(meta["last_date_time"])[:10].replace("-", "")
            else:
                logger.warning(f"Compressed GSLC {hit['_id']} has an unexpected id; skipping it")
                continue
            compressed.append({
                "id": hit["_id"],
                "last_date": last_date,
                "paths": [path for path in meta.get("product_s3_paths") or [] if path.endswith(".h5")],
            })

        self._compressed_cache[frame_id] = compressed
        return compressed

    def _get_compressed_gslcs(self, frame_id, sensing_date) -> tuple[bool, list[str], list[str], str]:
        """The m-1 most recent compressed GSLCs whose last date is strictly before the sensing date.

        Uses whatever compressed GSLCs actually exist in GRQ rather than computing the expected boundaries from the
        date sequence, so it holds for forward runs that follow a historical run, for later forward runs, and for
        dates that arrive out of order. When none exists before the date, none is required: the frame's first window
        (DISP-S1's "early window"), which is how a frame with no historical run starts.

        Returns (satisfied, ids, paths, detail)."""
        needed = self.m - 1
        if needed <= 0:
            return True, [], [], "no compressed GSLCs required (m=1)"

        try:
            by_last_date = {}
            for compressed in self._get_all_compressed_gslcs(frame_id):
                if compressed["last_date"] >= sensing_date:
                    continue
                # A group's compressed GSLC republished under a new creation time: the newest id wins
                current = by_last_date.get(compressed["last_date"])
                if current is None or compressed["id"] > current["id"]:
                    by_last_date[compressed["last_date"]] = compressed

            if not by_last_date:
                self._msg("compressed GSLCs not required (early)",
                          f"Compressed GSLCs: none found before {sensing_date}")
                return True, [], [], "no compressed GSLCs required (early window)"

            required = [by_last_date[date] for date in sorted(by_last_date)[-needed:]]
            detail = f"{len(required)} compressed GSLCs [{', '.join(item['last_date'] for item in required)}]"
            self._msg(f"compressed GSLCs {len(required)}/{needed} ok", f"Compressed GSLCs: {detail}")
            # Sorted, not in hit order: two evaluations of one state config must build identical metadata, so their
            # job submissions share a payload hash and HySDS dedups them
            return (True, sorted(item["id"] for item in required),
                    sorted(path for item in required for path in item["paths"]), detail)
        except Exception as e:
            logger.warning(f"Error checking compressed GSLCs: {e}")
            self._msg("compressed GSLCs error", f"Compressed GSLCs: error checking: {e}")
            return False, [], [], f"error: {e}"

    def _cgslc_exists_at_boundary(self, frame_id, last_date) -> bool:
        """Whether a compressed GSLC of the frame already ends on this date."""
        self._refresh_index(c.COMPRESSED_GSLC_INDEX)
        self._compressed_cache.pop(frame_id, None)
        return any(compressed["last_date"] == last_date for compressed in self._get_all_compressed_gslcs(frame_id))

    def _determine_save_compressed(self, frame_id, sensing_date) -> bool:
        """Whether this job saves the compressed GSLC of the group ending with this date.

        Counts dates from the latest compressed GSLC's last date, which continues the chain from wherever the
        historical run (or an earlier forward job) left off, and saves on the k-th date after it. With no
        compressed GSLC before the date, counts from the start of the date sequence (the first group of a frame)."""
        try:
            prior_last_dates = [compressed["last_date"] for compressed in self._get_all_compressed_gslcs(frame_id)
                                if compressed["last_date"] < sensing_date]
            all_dates = self._get_all_dates_sorted(frame_id)

            if not prior_last_dates:
                if sensing_date not in all_dates:
                    return False
                return (all_dates.index(sensing_date) + 1) % self.k == 0

            anchor = max(prior_last_dates)
            count = len([date for date in all_dates if anchor < date <= sensing_date])
            return count > 0 and count % self.k == 0
        except Exception as e:
            logger.warning(f"Error determining save_compressed_slc: {e}")
            return False

    def _get_pending_boundaries(self, frame_id, sensing_date) -> list[str]:
        """The earlier boundaries (YYYYMMDD) whose compressed GSLC this state config still waits for."""
        try:
            published = {compressed["last_date"] for compressed in self._get_all_compressed_gslcs(frame_id)}
            return compute_pending_boundaries(
                self._get_all_dates_sorted(frame_id),
                self._historical_boundaries(frame_id) if self._processing_mode_enabled else [],
                published, self.k, self.m, sensing_date)
        except Exception as e:
            logger.warning(f"Frame {frame_id}: pending-boundary computation failed: {e}. Treating as none pending.")
            return []

    # ------------------------------------------------------------------
    # GUNWs
    # ------------------------------------------------------------------

    def _get_gunw_paths(self, frame_id, frame, window_entries, compressed_paths) -> list[str]:
        """The S3 paths of the GUNWs the job can use, or none.

        The job uses the window's GSLCs without the one that overlaps a compressed GSLC, and the PGE accepts exactly
        one fewer GUNW than GSLCs, so the GUNWs are those chaining through the dates left (one for each two
        consecutive dates, or none). A run that drops the overlapping GSLC therefore gets GUNWs only if NISAR made
        one that spans the dropped date. Looked up on every evaluation, as DISP-S1 resolves its static layers and
        ionosphere files, and cached per evaluator."""
        gslc_paths = [path for entry in window_entries for path in entry[c.GSLC_PRODUCT_S3_PATHS]]
        kept_paths = set(drop_gslcs_overlapping_compressed(gslc_paths, compressed_paths))
        kept = [entry for entry in window_entries
                if all(path in kept_paths for path in entry[c.GSLC_PRODUCT_S3_PATHS])]
        granule_ids = tuple(sorted(entry[c.GSLC_GRANULE_ID] for entry in kept))

        cache_key = (frame_id, granule_ids)
        if cache_key not in self._gunw_cache:
            settings = SettingsConf().cfg
            cmr_hostname, token, _, _, _ = get_cmr_token("OPS", settings)
            gslcs = [parse_gslc_granule_id(granule_id) for granule_id in granule_ids]
            granules = select_gunw_granules(frame_id, frame.mode, gslcs, token, cmr_hostname, settings, logger)
            self._gunw_cache[cache_key] = [granule["s3_url"] for granule in granules]

        gunw_paths = self._gunw_cache[cache_key]
        self._msg(f"GUNWs {len(gunw_paths)}", f"GUNWs: {len(gunw_paths)} for {len(kept)} GSLCs")
        return gunw_paths

    # ------------------------------------------------------------------
    # Cascades
    # ------------------------------------------------------------------

    def _re_evaluate_non_final(self, frame_id, after_sensing_date=None, reason="compressed GSLC published"):
        """Re-evaluate the frame's state configs that are not final yet, oldest first.

        Triggered when a compressed GSLC is published for the frame, and for a late date. Catches state configs
        whose window was incomplete, and complete ones whose compressed GSLCs were pending: re-evaluation drops the
        published boundary from pending, flips compressed_gslc_final to true, and fires the job. State configs
        already final are skipped: their job has fired or is about to, and re-evaluating them could fire a second
        one with different inputs, breaking the state config to product pairing accountability relies on."""
        try:
            # Force a refresh so a sibling job's earlier write to compressed_gslc_final is visible to this query
            self._refresh_index(f"grq_*_{c.DISP_NI_KCYCLE_STATE_CONFIG}*")
            self._compressed_cache.pop(frame_id, None)
            pending = query_non_final_state_configs(self.es_conn, frame_id, self.k, self.m, after_sensing_date)

            if not pending:
                self._msg("no non-final state configs", f"No non-final state configs for frame={frame_id}")
                return

            self._msg(f"re-eval {len(pending)} non-final",
                      f"Re-evaluating {len(pending)} non-final state configs for frame={frame_id} ({reason})")

            # oldest first, so an earlier boundary is recomputed before the state configs counting from it
            for hit in sorted(pending, key=lambda h: h.get("_source", h).get("metadata", {}).get(c.SENSING_DATE, "")):
                meta = hit.get("_source", hit).get("metadata", {})
                if meta.get(c.SENSING_DATE):
                    logger.info(f"Re-evaluating non-final state config for sensing_date={meta[c.SENSING_DATE]}")
                    self._evaluate_k_cycle(frame_id, meta[c.SENSING_DATE], force_publish=True, cascade=False)

        # Intentionally non-fatal: a failed re-evaluation of one state config should not crash the evaluator. The
        # compressed GSLC trigger provides the retry mechanism.
        except Exception as e:
            logger.warning(f"Error during re-evaluation of non-final state configs: {e}")

    def _re_evaluate_later_non_final(self, frame_id, sensing_date):
        """Re-evaluate the frame's later state configs that have not fired, after a late date.

        When a date arrives after the dates that follow it, their windows (built without it) change."""
        self._re_evaluate_non_final(frame_id, after_sensing_date=sensing_date,
                                    reason=f"date {sensing_date} may change their windows")


@exec_wrapper
def evaluate():
    """HySDS job entry point."""
    jc = JobContext("_context.json")
    job_context = jc.ctx

    product_metadata = job_context.get("product_metadata", {})
    metadata = product_metadata.get("metadata", {})
    input_dataset_id = job_context.get("input_dataset_id")
    dataset_type = job_context.get("dataset_type", "")
    force_publish = job_context.get("force_publish", False)

    k = int(job_context.get("k", 15))
    m = int(job_context.get("m", 6))

    es_conn = es_conn_util.get_es_connection(logger)

    evaluator = DispNiKCycleEvaluator(es_conn, k=k, m=m)
    evaluator.evaluate(input_dataset_id, metadata, dataset_type, force_publish=force_publish)


if __name__ == "__main__":
    evaluate()

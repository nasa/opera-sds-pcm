"""Constants for DISP-NI forward processing: the L2_GSLC_NI records and the k-cycle state-config metadata fields.

A trimmed copy of data_subscriber/cslc/disp_s1_constants.py: a DISP-NI date is one GSLC, so there are no per-date
state configs, bursts, static layers, ionosphere files or gap/blackout/skip markers.
"""

# State-config type (used as ES index suffix via grq_*_{type})
DISP_NI_KCYCLE_STATE_CONFIG = "disp_ni-kcycle-state-config"

GSLC_DATASET_TYPE = "L2_GSLC_NI"
COMPRESSED_GSLC_DATASET_TYPE = "L2_GSLC_COMPRESSED"
GUNW_DATASET_TYPE = "L2_GUNW_NI"

GSLC_INDEX = "grq_*_l2_gslc_ni-*"
COMPRESSED_GSLC_INDEX = "grq_*_l2_gslc_compressed*"
GSLC_CATALOG_INDEX = "gslc_catalog*"

# Batch procs of DISP-NI historical processing (tools/pcm_batch.py), in GRQ
BATCH_PROC_INDEX = "batch_proc"
HISTORICAL_BATCH_PROC_JOB_TYPE = "gslc_query_hist"

# Fields of the metadata-only L2_GSLC_NI dataset that gslc_catalog_ingest writes, one per GSLC
GSLC_GRANULE_ID = "granule_id"
GSLC_NISAR_FRAME = "nisar_frame"
GSLC_TRACK = "track"
GSLC_FRAME = "frame"
GSLC_ACQUISITION_TS = "acquisition_ts"
GSLC_MODE = "mode"
GSLC_POLARIZATION = "polarization"
GSLC_COVERAGE = "coverage"
GSLC_CRID = "crid"
GSLC_PRODUCT_S3_PATHS = "product_s3_paths"
GSLC_PRODUCT_HTTPS_PATHS = "product_https_paths"
GSLC_CATALOG_INGEST = "catalog_ingest"
GSLC_REVISION_ID = "revision_id"
GSLC_REVISION_DATE = "revision_date"

# Shared fields
STATE_CONFIG_TYPE = "state_config_type"
FRAME_ID = "frame_id"
ACQUISITION_CYCLE = "acquisition_cycle"
SENSING_DATE = "sensing_date"
BOUNDING_BOX = "bounding_box"
IS_COMPLETE = "is_complete"
COMPLETENESS_REASON = "completeness_reason"

# State-config fields
K = "k"
M = "m"
WINDOW_SENSING_DATES = "window_sensing_dates"
WINDOW_ENTRIES = "window_entries"
DATES_COMPLETE = "dates_complete"
DATES_EXPECTED = "dates_expected"
ALL_DATES_COMPLETE = "all_dates_complete"
PRODUCT_PATHS = "product_paths"
FREQUENCY = "frequency"
POLARIZATION = "polarization"
PROCESSING_MODE = "processing_mode"
PROCESSING_MODE_FORWARD = "forward"
SAVE_COMPRESSED_SLC = "save_compressed_slc"
COMPRESSED_GSLC_SATISFIED = "compressed_gslc_satisfied"
COMPRESSED_GSLC_IDS = "compressed_gslc_ids"
COMPRESSED_GSLC_PENDING = "compressed_gslc_pending"
COMPRESSED_GSLC_FINAL = "compressed_gslc_final"

# Orthogonal exclusion marker: the CBDB does not list this acquisition, and the date falls on or before the
# frame's last CBDB date -- so the CBDB deliberately left it out. Such a date takes no window slot. Recorded for
# accountability only: the evaluator recomputes exclusion from the deployed CBDB rather than trusting the field.
DB_EXCLUDED = "db_excluded"

# Informational (never gates the trigger): the window holds a pair of consecutive dates further apart than the
# large-gap threshold. TODO(OPERA-2732): set by the large-gap handling.
LARGE_GAP = "large_gap"

# Generic state-config supersession marker, as in DISP-S1: the trigger-SCIFLO_L3_DISP_NI user_rule excludes any
# state config with superseded_by, leaving is_complete with its structural meaning.
SUPERSEDED_BY = "superseded_by"
SUPERSEDED_AT = "superseded_at"
# A compressed GSLC already exists at this state config's date, so a forward job would re-emit it
SUPERSEDED_BY_EXISTING_CGSLC = "existing_cgslc"
# The CBDB places the date in a whole group (historical) or in a frame with no whole group (no_run): the
# historical batch owns or skips it, so the forward job must not fire for it
SUPERSEDED_BY_HISTORICAL_PROCESSING = "historical_processing"

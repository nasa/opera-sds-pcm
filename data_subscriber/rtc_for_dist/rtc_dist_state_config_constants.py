# Dataset constants

RTC_DS                    = 'L2_RTC_S1'
RTC_BATCH                 = 'L2_RTC_S1_BATCH'
RTC_BASELINE_STATE_CONFIG = 'rtc-dist-s1-baseline-state-config'

# ES patterns

RTC_DATASET_ES_PATTERN               = "grq_*_l2_rtc_s1-*"
RTC_BATCH_DATASET_ES_PATTERN         = "grq_*_l2_rtc_s1_batch-*"
RTC_BASELINE_STATE_CONFIG_ES_PATTERN = f"grq_*_{RTC_BASELINE_STATE_CONFIG}-*"

# Field constants

STATE_CONFIG_TYPE             = "state_config_type"
BURST_ID                      = "burst_id"
TRACK_NUMBER                  = "track_number"
SUBSWATH                      = "subswath"
SENSOR                        = "sensor"
POLARIZATION_SET              = "polarization_set"
ACQUISITION_TIME              = "acquisition_time"
RTC_ID                        = "rtc_id"
INDEX                         = "index"
RTC_URLS                      = "rtc_urls"
CURRENT_BURST                 = "current_burst"
BASELINE_BURSTS               = "baseline_bursts"
EXPECTED_BASELINE_BURST_COUNT = "expected_baseline_burst_count"
FOUND_BASELINE_BURST_COUNT    = "found_baseline_burst_count"
IS_COMPLETE                   = "is_complete"
IS_RUNNABLE                   = "is_runnable"
COMPLETE_RUNNABLE_REASON      = "complete_runnable_reason"
IS_SKIPPED                    = "is_skipped"
SKIPPED_REASON                = "skipped_reason"
RE_EVALS_REMAINING            = "re_evals_remaining"
LAST_EVAL_TIME                = "last_evaluation_time"

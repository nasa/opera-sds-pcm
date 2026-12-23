"""
RTC-DIST-S1 Baseline Evaluator

Triggered by RTC production or manual batch ingest or on-demand/timer'd re-evaluation.

For a given "current" RTC-S1 burst product, queries for all RTC products fitting a multi-lookback disturbance baseline,
creating a Baseline State Config for each.
"""
import os
import shutil
from datetime import datetime, timezone

from data_subscriber.cslc.disp_s1_state_config import find_state_config
from data_subscriber.rtc_for_dist import rtc_dist_state_config_constants as c
from data_subscriber.rtc_for_dist.dist_state_config_utils import TIME_FMT, refresh_index, \
    rtc_burst_id_track_number_and_subswath, get_or_update_rtc
from opera_commons.logger import get_logger
from util.common_util import create_state_config_dataset
from util.conf_util import SettingsConf

logger = get_logger()

DEFAULT_BASELINE_CONFIG = [
    {
        'LOOKBACK_DAYS': 365,
        'WIDTH': 60,
        'SIZE': 4
    },
    {
        'LOOKBACK_DAYS': 730,
        'WIDTH': 60,
        'SIZE': 3
    },
    {
        'LOOKBACK_DAYS': 1095,
        'WIDTH': 60,
        'SIZE': 3
    },
]
DEFAULT_INIT_RE_EVAL_COUNT = 6

VALID_POL_SETS = [
    {'VV', 'VH'},
    {'HH', 'HV'}
]

class RTCBaselineEvaluator:
    """Evaluates RTC-DIST baseline completeness"""

    def __init__(self, es_conn):
        self.es_conn = es_conn
        self.settings = SettingsConf().cfg
        self.msgs = []
        self.msg_details = ""

    def _msg(self, short, detail=""):
        """Append a terse message for Figaro and an optional detail line."""
        self.msgs.append(short)
        if detail:
            self.msg_details += detail + "\n"

    def evaluate(self, input_dataset_id: str, metadata: dict, dataset_type: str, force_publish: bool = False):
        """
        TODO
        """
        pass

    def _evaluate_baseline(
            self,
            burst_id: str,
            acquisition_time: datetime,
            sensor: str,
            polarization_set: str,
            force_publish: bool = False
    ):
        """
        Evaluate the completeness of a given RTC baseline at a given acquisition time, sensor and polarization set.
        """
        sc_id = self._get_sc_id(burst_id, acquisition_time, sensor, polarization_set)

        logger.info(f'Evaluating state config {sc_id}')

        refresh_index(self.es_conn, c.RTC_BASELINE_STATE_CONFIG_ES_PATTERN)
        existing_state_config, sc_index = find_state_config(self.es_conn, sc_id, c.RTC_BASELINE_STATE_CONFIG)

        if not force_publish and existing_state_config.get(c.IS_COMPLETE, False):
            logger.info(f'State config {sc_id} is already complete and will be skipped')
            self._msg(
                f'{sc_id} already complete',
                f'State config {sc_id} is already complete and will be skipped'
            )
            return None

        baseline_config = self.settings.get('DIST_S1_TRIGGERING', {}).get('BASELINE', {}).get('LOOKBACK_WINDOWS', None)

        if not baseline_config:
            baseline_config = DEFAULT_BASELINE_CONFIG

        current_burst = existing_state_config.get(c.CURRENT_BURST, None)
        baseline_bursts = existing_state_config.get(c.BASELINE_BURSTS, [])

        expected_baseline_burst_count = sum(window['SIZE'] for window in baseline_config)

        current_id, current_index, current_urls, current_pols = get_or_update_rtc(
            self.es_conn,
            burst_id,
            acquisition_time,
            sensor,
            rtc_id=current_burst.get(c.RTC_ID, None) if current_burst else None,
            index=current_burst.get(c.INDEX, None) if current_burst else None,
        )

        logger.info(f'Identified current burst: {current_id} with polarization set: {polarization_set}')

        current_burst = {
            c.RTC_ID: current_id,
            c.INDEX: current_index,
            c.RTC_URLS: current_urls,
        }

        if current_pols not in VALID_POL_SETS:
            logger.info(f'Invalid polarization set {current_pols} so this baseline will be marked as skipped')
            self._msg(
                f'{sc_id} skipped with invalid polarization set {current_pols}',
                f'State config {sc_id} marked as skipped with invalid polarization set {current_pols}'
            )
            self._create_sc(sc_id, burst_id, acquisition_time, sensor, ''.join(current_pols), current_burst,
                            [], expected_baseline_burst_count, 0, baseline_config,
                            skip_reason=f'RTC does not contain a valid set of polarizations: {current_pols}')
            return

        for window in baseline_config:
            baseline_bursts.append(
                self._query_rtc_baseline(
                    burst_id, acquisition_time, sensor, window['LOOKBACK_DAYS'], window['WIDTH'], window['SIZE']
                )
            )


    def _query_rtc_baseline(self, burst_id: str, acquisition_time: datetime, sensor: str, lookback_days: int, width: int, size: int):
        ...


    def _create_sc(self, sc_id, burst_id, acquisition_time: datetime, sensor, polarization_set, current_burst,
                   baseline_bursts, expected_baseline_burst_count, re_evals_remaining, baseline_config,
                   skip_reason=None, geojson=None):
        track, subswath = rtc_burst_id_track_number_and_subswath(burst_id)

        if skip_reason is None:
            found_baseline_burst_count = sum(len(window) for window in baseline_bursts)

            is_complete = found_baseline_burst_count == expected_baseline_burst_count
            is_runnable = all(any(window) for window in baseline_bursts)

            if is_complete:
                reason = f'All baseline windows are complete: {found_baseline_burst_count} / {expected_baseline_burst_count}'
            else:
                window_breakdown = ''

                for i, (window, window_config) in enumerate(zip(baseline_bursts, baseline_config), start=1):
                    if not window:
                        window_breakdown += f'window {i}: empty'
                    elif len(window) == window_config['SIZE']:
                        continue
                    else:
                        window_breakdown += f'window {i}: {len(window)} bursts of {window_config["SIZE"]}'

                if is_runnable:
                    reason = f'All baseline windows have bursts, but still have room for more: {window_breakdown}'
                else:
                    reason = f'At least one baseline window is empty: {window_breakdown}'

            metadata = {
                "id": sc_id,
                c.STATE_CONFIG_TYPE: c.STATE_CONFIG_TYPE,
                c.BURST_ID: burst_id,
                c.TRACK_NUMBER: track,
                c.SUBSWATH: subswath,
                c.SENSOR: sensor,
                c.POLARIZATION_SET: polarization_set,
                c.ACQUISITION_TIME: acquisition_time.strftime(TIME_FMT),
                c.CURRENT_BURST: current_burst,
                c.BASELINE_BURSTS: baseline_bursts,
                c.EXPECTED_BASELINE_BURST_COUNT: expected_baseline_burst_count,
                c.FOUND_BASELINE_BURST_COUNT: found_baseline_burst_count,
                c.IS_COMPLETE: is_complete,
                c.IS_RUNNABLE: is_runnable,
                c.COMPLETE_RUNNABLE_REASON: reason,
                c.IS_SKIPPED: False,
                c.SKIPPED_REASON: None,
                c.RE_EVALS_REMAINING: re_evals_remaining,
            }
        else:
            metadata = {
                "id": sc_id,
                c.STATE_CONFIG_TYPE: c.STATE_CONFIG_TYPE,
                c.BURST_ID: burst_id,
                c.TRACK_NUMBER: track,
                c.SUBSWATH: subswath,
                c.SENSOR: sensor,
                c.POLARIZATION_SET: polarization_set,
                c.ACQUISITION_TIME: acquisition_time.strftime(TIME_FMT),
                c.CURRENT_BURST: current_burst,
                c.BASELINE_BURSTS: [],
                c.EXPECTED_BASELINE_BURST_COUNT: expected_baseline_burst_count,
                c.FOUND_BASELINE_BURST_COUNT: 0,
                c.IS_COMPLETE: False,
                c.IS_RUNNABLE: False,
                c.COMPLETE_RUNNABLE_REASON: None,
                c.IS_SKIPPED: True,
                c.SKIPPED_REASON: skip_reason,
                c.RE_EVALS_REMAINING: 0,
            }

        metadata[c.LAST_EVAL_TIME] = datetime.now(tz=timezone.utc).strftime(TIME_FMT)

        # Remove existing dataset dir if present (will be recreated)
        if os.path.isdir(sc_id):
            shutil.rmtree(sc_id)

        logger.info(f"Creating state config: {sc_id} (baseline={metadata[c.FOUND_BASELINE_BURST_COUNT]}/"
                    f"{expected_baseline_burst_count}, complete: {metadata[c.IS_COMPLETE]}, runnable: "
                    f"{metadata[c.IS_RUNNABLE]}, skipped: {metadata[c.IS_SKIPPED]})")

        create_state_config_dataset(
            dataset_name=sc_id,
            metadata=metadata,
            start_time=acquisition_time.strftime('%Y-%m-%dT%H:%M:%SZ'),  # TODO: Replace with earliest baseline time?
            end_time=acquisition_time.strftime('%Y-%m-%dT%H:%M:%SZ'),
            dataset_type=c.RTC_BASELINE_STATE_CONFIG,
            geojson=geojson,
        )

        return sc_id, metadata

    @staticmethod
    def _get_sc_id(burst_id: str, acquisition_time: datetime, sensor: str, polarization_set: str) -> str:
        return f'rtc_dist-s1_baseline_{burst_id}_{acquisition_time.strftime(TIME_FMT)}_{sensor}_{polarization_set}'

import sys
from datetime import datetime, timedelta, timezone
from itertools import chain
from os import getcwd
from os.path import join
from typing import Generator, Tuple

from opera_commons.logger import logger
from util.exec_util import run_as_subprocess, join_subprocess

from .backfill import Backfill
from .utils import s3_text_lines, get_data_subscriber_script_path

_SLC_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-s1-slc'
_RTC_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-RTC-S1'
_CSLC_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-CSLC-S1'
_LATENCY_CUTOFF = timedelta(hours=12)  # TODO: Determine proper cutoff age w/ team


class SLCBackfill(Backfill):
    _product_type = 'HLS'

    @classmethod
    def input_granules_from_metadata(cls, metadata: dict, base_url: str) -> Generator[str, None, None]:
        slc_report = metadata['report_data'][_SLC_ACCOUNTABILITY_KEY]
        rtc_report = metadata['report_data'][_RTC_ACCOUNTABILITY_KEY]
        cslc_report = metadata['report_data'][_CSLC_ACCOUNTABILITY_KEY]

        missing_input_count = rtc_report['data']['missing_burst_count'] + cslc_report['data']['missing_burst_count']

        if missing_input_count > 0:
            acc_file_urls = []

            for attachment in slc_report['attachments']:
                if attachment['ContentType'] == 'text/plain':
                    acc_file_urls.append(join(base_url, attachment['FileName']))

            for line in chain.from_iterable(s3_text_lines(url) for url in acc_file_urls):
                yield line
        else:
            logger.info('No missing SLC inputs to submit!')

    @classmethod
    def should_submit_input_granule(cls, input_granule: str) -> Tuple[bool, str | None]:
        granule_timestamp = input_granule[33:48]
        granule_timestamp = datetime.strptime(granule_timestamp, '%Y%m%dT%H%M%S')

        granule_age = datetime.now(timezone.utc).replace(tzinfo=None) - granule_timestamp

        if granule_age < _LATENCY_CUTOFF:
            return False, f'Granule is too new: {granule_age}'

        return True, ''

    @classmethod
    def submit_input_granule(cls, input_granule: str) -> Tuple[bool, str]:
        sensor = input_granule[2]
        collection = f'SENTINEL-1{sensor}_SLC'

        queue = 'opera-job_worker-slc_data_download'

        cmd = [
            sys.executable,
            '-u',
            get_data_subscriber_script_path(),
            'query',
            '-c', collection,
            '--job-queue', queue,
            '--chunk-size', '1',
            '--provider', 'ASF',
            '--processing-mode', 'reprocessing',
            '--native-id', input_granule
        ]

        p = run_as_subprocess(cmd, getcwd())
        status, _, stderr = join_subprocess(p)

        return status == 0, stderr

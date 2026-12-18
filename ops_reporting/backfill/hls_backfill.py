import sys
from datetime import datetime, timedelta, timezone
from os import getcwd
from os.path import join
from typing import Generator, Tuple

from opera_commons.logger import logger
from util.exec_util import run_as_subprocess, join_subprocess

from .backfill import Backfill
from .utils import s3_text_lines, get_data_subscriber_script_path

_HLS_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-DSWx-HLS'
_LATENCY_CUTOFF = timedelta(hours=2.5)  # TODO: Determine proper cutoff age w/ team


class HLSBackfill(Backfill):
    _product_type = 'HLS'

    @classmethod
    def input_granules_from_metadata(cls, metadata: dict, base_url: str) -> Generator[str, None, None]:
        hls_report = metadata['report_data'][_HLS_ACCOUNTABILITY_KEY]
        missing_input_count = hls_report['data']['overall_counts']['hls_to_no_dswx']

        if missing_input_count > 0:
            acc_file_name = None

            for attachment in hls_report['attachments']:
                if attachment['ContentType'] == 'text/plain':
                    acc_file_name = attachment['FileName']
                    break

            if acc_file_name is None:
                raise Exception(f'Could not find HLS accountability file')

            acc_file_url = join(base_url, acc_file_name)

            for line in s3_text_lines(acc_file_url):
                yield line
        else:
            logger.info('No missing HLS inputs to submit!')

    @classmethod
    def should_submit_input_granule(cls, input_granule: str) -> Tuple[bool, str | None]:
        granule_timestamp = input_granule.split('.')[3]
        granule_timestamp = datetime.strptime(granule_timestamp, '%Y%jT%H%M%S')

        granule_age = datetime.now(timezone.utc).replace(tzinfo=None) - granule_timestamp

        if granule_age < _LATENCY_CUTOFF:
            return False, f'Granule is too new: {granule_age}'

        return True, ''

    @classmethod
    def submit_input_granule(cls, input_granule: str) -> Tuple[bool, str]:
        sensor = input_granule[4]
        collection = f'HLS{sensor}30'

        queue = 'opera-job_worker-hls_data_download'

        cmd = [
            sys.executable,
            '-u',
            get_data_subscriber_script_path(),
            'query',
            '-c', collection,
            '--job-queue', queue,
            '--chunk-size', '1',
            '--processing-mode', 'reprocessing',
            '--native-id', input_granule
        ]

        p = run_as_subprocess(cmd, getcwd())
        status, _, stderr = join_subprocess(p)

        return status == 0, stderr

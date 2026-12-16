import sys
from importlib.util import find_spec
from os import getcwd
from os.path import join
from typing import Generator, Tuple

from opera_commons.logger import logger
from util.exec_util import run_as_subprocess, join_subprocess

from .backfill import Backfill
from .utils import s3_text_lines

_DSWX_S1_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-DSWx-S1'


class DSWX_S1_Backfill(Backfill):
    _product_type = 'HLS'

    @classmethod
    def input_granules_from_metadata(cls, metadata: dict, base_url: str) -> Generator[str]:
        hls_report = metadata['report_data'][_DSWX_S1_ACCOUNTABILITY_KEY]
        missing_input_count = hls_report['data']['total_reduced_native_id_count']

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
            logger.info('No missing RTC for DSWx-S1 inputs to submit!')

    @classmethod
    def submit_input_granule(cls, input_granule: str) -> Tuple[bool, str]:
        cmd = [
            sys.executable,
            '-u',
            find_spec('tools.submit_dswx_sar_query').origin,
            'S1',
            '--native-id', input_granule
        ]

        p = run_as_subprocess(cmd, getcwd())
        status, _, stderr = join_subprocess(p)

        return status == 0, stderr

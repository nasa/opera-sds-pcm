from datetime import datetime
from os.path import join
from typing import Generator, Tuple

from opera_commons.logger import logger
from util.conf_util import SettingsConf
from tools.submit_dswx_sar_query import submit_catalog_ingest_job as submit_dswx_sar_query

from .backfill import Backfill
from .utils import s3_text_lines

_DSWX_S1_ACCOUNTABILITY_KEY = 'ACCOUNTABILITY-DSWx-S1'


class DSWX_S1_Backfill(Backfill):
    _product_type = 'DSWx-S1'

    @classmethod
    def input_granules_from_metadata(cls, metadata: dict, base_url: str) -> Generator[str, None, None]:
        dswx_report = metadata['report_data'][_DSWX_S1_ACCOUNTABILITY_KEY]
        missing_input_count = dswx_report['data']['total_reduced_native_id_count']

        if missing_input_count > 0:
            acc_file_name = None

            for attachment in dswx_report['attachments']:
                if attachment['ContentType'] == 'text/plain':
                    acc_file_name = attachment['FileName']
                    break

            if acc_file_name is None:
                raise Exception(f'Could not find DSWx-S1 accountability file')

            acc_file_url = join(base_url, acc_file_name)

            for line in s3_text_lines(acc_file_url):
                yield line
        else:
            logger.info('No missing RTC for DSWx-S1 inputs to submit!')

    @classmethod
    def submit_input_granule(cls, input_granule: str) -> Tuple[bool, str]:
        settings = SettingsConf().cfg
        job_release = settings['RELEASE_VERSION']

        try:
            submit_dswx_sar_query(
                datetime(1970, 1, 1),
                datetime(3000, 1, 1),
                False,
                None,
                input_granule,
                None,
                'job-rtc_catalog_ingest',
                job_release,
                'job-RTC_catalog_ingest',
            )
            return True, ''
        except Exception as e:
            return False, str(e)

from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Generator, Tuple

from opera_commons.logger import logger

from .utils import get_dataset_base_url


class Backfill(ABC):
    _product_type = None

    @classmethod
    @abstractmethod
    def input_granules_from_metadata(cls, metadata: dict, base_url: str) -> Generator[str | dict, None, None]:
        """
        Parses the input OPS report dataset and yields missing input granules for this product.

        :param metadata: OPS Report metadata document
        :param base_url: OPS Report dataset base URL
        """
        pass

    @classmethod
    def should_submit_input_granule(cls, input_granule: str | dict) -> Tuple[bool, str | None]:
        """
        Should a given input granule be submitted? By default, always return True. In the future,
        this should be implemented with more specific checks which may be product-specific.

        :param input_granule:
        :return: If the granule should be submitted
        """
        return True, None

    @classmethod
    @abstractmethod
    def submit_input_granule(cls, input_granule: str | dict) -> Tuple[bool, str]:
        """
        Submit the input granule backfill job.

        :param input_granule:
        :return: If job submission was successful, and error string if unsuccessful
        """
        pass

    @classmethod
    def _handle_granule_backfill(cls, granule: str | dict) -> Tuple[bool, str, Tuple[bool, str] | None]:
        if isinstance(granule, dict):
            granule_id = granule['id']
        else:
            granule_id = granule

        should_submit, reason = cls.should_submit_input_granule(granule)

        if should_submit:
            logger.info(f'Submitting input granule: {granule_id}')
            return True, granule_id, cls.submit_input_granule(granule)
        else:
            logger.info(f'Skipping input granule: {granule_id}: {reason}')
            return False, granule_id, None

    @classmethod
    def backfill(cls, product_metadata: dict, dataset_urls: list[str]) -> Tuple[int, int]:
        """
        From a given OPS Report metadata document, submit gap-filling jobs for all missing granules for a
        given product type.

        :param product_metadata: OPS Report metadata document
        :param dataset_urls: dataset base URLs as represented in GRQ

        :return: Tuple count: successes, failures
        """

        logger.info(f'Running backfill for product type: {cls._product_type}')

        successes = 0
        failures = 0

        with ThreadPoolExecutor() as pool:
            futures = []

            for input_granule in cls.input_granules_from_metadata(product_metadata, get_dataset_base_url(dataset_urls)):
                futures.append(pool.submit(cls._handle_granule_backfill, input_granule))

            for future in as_completed(futures):
                submitted, granule_id, outcome = future.result()
                if submitted:
                    success, reason = outcome
                    if success:
                        successes += 1
                    else:
                        logger.error(f'Failed to submit input granule: {granule_id}: {reason}')
                        failures += 1

        return successes, failures

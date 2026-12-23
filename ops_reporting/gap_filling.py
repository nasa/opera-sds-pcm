from opera_commons.logger import logger
from ops_reporting.backfill import get_backfill_products, get_backfill_cls_for_product
from util.common_util import create_info_message_files
from util.ctx_util import JobContext
from util.exec_util import exec_wrapper


@exec_wrapper
def run():
    """HySDS job entry point"""

    jc = JobContext("_context.json")
    job_context = jc.ctx

    product_metadata = job_context.get('product_metadata')['metadata']
    dataset_urls = job_context.get('dataset_urls')

    product_counts = []
    total_successes = 0
    total_failures = 0

    for product_type in get_backfill_products():
        logger.info(f'Running backfill job submissions for {product_type}')

        cls = get_backfill_cls_for_product(product_type)

        successes, failures = cls.backfill(product_metadata, dataset_urls)

        if successes + failures:
            logger.info(f'Completed backfill job submissions for {product_type}. '
                        f'{successes:,} jobs succeeded, {failures:,} jobs failed.')
            total_successes += successes
            total_failures += failures
        else:
            logger.info(f'No backfill job submissions needed for {product_type}.')
        product_counts.append((product_type, successes, failures))

    logger.info(f'Backfilling done. {total_successes:,} successes, {total_failures:,} failures')
    create_info_message_files(
        f'Backfilling: {total_successes:,} successes, {total_failures:,} failures',
        '\n'.join([f'{product_type} backfill: {successes:,} successes, {failures:,} failures' for
                   product_type, successes, failures in product_counts])
    )


if __name__ == '__main__':
    run()

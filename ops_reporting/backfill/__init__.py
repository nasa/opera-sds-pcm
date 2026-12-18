from typing import Type

from .backfill import Backfill

_BACKFILL_CLASSES = None


def __get_backfill_classes():
    global _BACKFILL_CLASSES
    if _BACKFILL_CLASSES is None:
        from .hls_backfill import HLSBackfill
        from .slc_backfill import SLCBackfill
        from .dswx_s1_backfill import DSWX_S1_Backfill
        _BACKFILL_CLASSES = {
            'hls': HLSBackfill,
            'slc': SLCBackfill,
            'dswx-s1': DSWX_S1_Backfill,
        }
    return _BACKFILL_CLASSES


def get_backfill_products():
    return list(__get_backfill_classes().keys())


def get_backfill_cls_for_product(product: str) -> Type[Backfill]:
    product = product.lower().replace('_', '-')

    backfill_classes = __get_backfill_classes()

    if product not in backfill_classes:
        raise ValueError(f'Backfill class {product} not recognized. '
                         f'Supported: {list(backfill_classes.keys())} (case-insensitive; _ and - interchangeable)')

    return backfill_classes[product]

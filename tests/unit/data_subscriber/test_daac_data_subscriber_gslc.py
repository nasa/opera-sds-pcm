"""NISAR GSLC routing in daac_data_subscriber.py.

GSLCs can now be queried for DISP-NI historical processing, so the collection needs its own
provider, product type and catalog. GSLC download is OPERA-2673, so every download path must
still refuse rather than fall through to a downloader built for another product. GUNW stays
survey-only.
"""

import argparse
import sys
from unittest.mock import MagicMock, patch

import pytest

# Test modules that run earlier may have stubbed hysds with a MagicMock, which is not a package, and
# the downloaders imported here reach hysds.utils through product2dataset. Stub that only in that case.
if isinstance(sys.modules.get("hysds"), MagicMock):
    sys.modules.setdefault("hysds.utils", MagicMock())

from data_subscriber import daac_data_subscriber, parser  # noqa: E402
from data_subscriber.cmr import (COLLECTION_TO_EXTENSIONS_FILTER_MAP, COLLECTION_TO_PRODUCT_TYPE_MAP,  # noqa: E402
                                 COLLECTION_TO_PROVIDER_MAP, COLLECTION_TO_PROVIDER_TYPE_MAP, Collection,
                                 ProductType, Provider)
from data_subscriber.gslc.gslc_catalog import GSLCProductCatalog  # noqa: E402


GSLC_COLLECTIONS = [Collection.NISAR_GSLC, Collection.NISAR_GSLC_PROVISIONAL]


@pytest.mark.parametrize("collection", GSLC_COLLECTIONS)
def test_gslc_has_its_own_provider_and_product_type(collection):
    assert COLLECTION_TO_PROVIDER_TYPE_MAP[collection] == Provider.ASF_NISAR_GSLC
    assert COLLECTION_TO_PRODUCT_TYPE_MAP[collection] == ProductType.NISAR_GSLC


@pytest.mark.parametrize("collection", GSLC_COLLECTIONS)
def test_every_gslc_collection_is_in_every_lookup_table(collection):
    # A name the tables lack passes the command line and then fails with a KeyError partway through a job
    assert collection in COLLECTION_TO_PROVIDER_MAP
    assert collection in COLLECTION_TO_EXTENSIONS_FILTER_MAP


def test_the_two_gslc_collections_are_the_provisional_and_validated_ones():
    assert Collection.NISAR_GSLC == "NISAR_L2_GSLC_V1"
    assert Collection.NISAR_GSLC_PROVISIONAL == "NISAR_L2_GSLC_PROVISIONAL_V1"


@pytest.mark.parametrize("collection", GSLC_COLLECTIONS)
def test_the_query_command_accepts_either_gslc_collection(collection):
    args = parser.create_parser().parse_args(["query", f"--collection-shortname={collection}"])

    assert args.collection == collection


def test_gunw_keeps_its_survey_only_placeholders():
    assert COLLECTION_TO_PROVIDER_TYPE_MAP[Collection.NISAR_GUNW] == Provider.ASF
    assert COLLECTION_TO_PRODUCT_TYPE_MAP[Collection.NISAR_GUNW] == ProductType.SLC


@pytest.mark.parametrize("collection", GSLC_COLLECTIONS)
def test_gslc_query_dispatches_to_the_gslc_query_class(collection):
    args = argparse.Namespace(collection=collection)

    with patch.object(daac_data_subscriber, "GslcCmrQuery") as query_class:
        daac_data_subscriber.run_query(args, None, MagicMock(), "cmr", "job-1", {})

    query_class.assert_called_once()
    query_class.return_value.run_query.assert_called_once()


@pytest.mark.parametrize("collection", GSLC_COLLECTIONS)
def test_gslc_query_catalogs_into_the_gslc_catalog(collection):
    es_conn = daac_data_subscriber.supply_es_conn(argparse.Namespace(collection=collection))

    assert isinstance(es_conn, GSLCProductCatalog)
    assert es_conn.ES_INDEX_PATTERNS == "gslc_catalog*"


def test_gslc_download_dispatches_to_the_gslc_downloader():
    args = argparse.Namespace(provider=Provider.ASF_NISAR_GSLC)

    with patch.object(daac_data_subscriber, "AsfDaacGslcDownload") as downloader_class:
        daac_data_subscriber.run_download(args, None, MagicMock(), None, None, None, "cmr", "job-1")

    downloader_class.assert_called_once_with(Provider.ASF_NISAR_GSLC)
    downloader_class.return_value.run_download.assert_called_once()


@pytest.mark.parametrize("argv", [
    ["full", "-c", Collection.NISAR_GSLC],
    ["full", "-c", Collection.NISAR_GSLC_PROVISIONAL],
    ["query", "-c", Collection.NISAR_GUNW],
    ["full", "-c", Collection.NISAR_GUNW],
], ids=["gslc_full", "provisional_gslc_full", "gunw_query", "gunw_full"])
def test_unsupported_subcommands_are_refused_before_anything_runs(argv):
    with patch.object(daac_data_subscriber, "supply_job_id") as supply_job_id, \
            pytest.raises(NotImplementedError, match="is not supported for"):
        daac_data_subscriber.run(["daac_data_subscriber.py", *argv])

    supply_job_id.assert_not_called()

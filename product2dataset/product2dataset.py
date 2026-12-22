"""
Code to convert PGE outputs to HySDS-style datasets.

@author: mcayanan
Adapted for OPERA PCM by Scott Collins

"""
from __future__ import print_function

import glob
import json
import os
import re
import shutil
import subprocess
import sys
import traceback
from copy import deepcopy
from datetime import timezone
from pathlib import PurePath, Path
from typing import Union, Tuple

from dateutil.parser import parse
from more_itertools import one
from more_itertools.more import first

import product2dataset.iso_xml_reader as iso_xml_reader
from opera_commons.constants import product_metadata as pm
from opera_commons.logger import logger
from data_subscriber.cslc_utils import build_ccslc_m_index
from data_subscriber.cslc.disp_s1_ccslc_set import create_ccslc_set_dataset, is_ccslc_id
from data_subscriber.rtc.rtc_batch import create_rtc_batch_dataset
from extractor import extract
from rtc_utils import determine_acquisition_cycle_for_rtc_granule
from util import datasets_json_util, job_json_util
from util.checksum_util import create_dataset_checksums
from util.conf_util import SettingsConf, PGEOutputsConf

PRIMARY_KEY = "Primary"
SECONDARY_KEY = "Secondary"
OPTIONAL_KEY = "Optional"
DEFAULT_HASH_ALGO = "sha256"
DATASETS_DIR_NAME = "datasets"


def convert(
        work_dir: str,
        product_dir: str,
        pge_name: str,
        rc_file: str = None,
        pge_output_conf_file: str = None,
        settings_conf_file: Union[str, SettingsConf, dict, None] = None,
        extra_met: dict = None,
        **kwargs
) -> list:
    """Convert a PGE product (directory of files) into a list of datasets.

    :param work_dir: The working directory (Verdi workspace) the worker executes jobs from.
    :param product_dir: Local filepath to the product.
    :param pge_name: PGE outputs config entry key. See `PGEOutputsConf`.
    :param rc_file: Local filepath to the RunConfig file.
    :param pge_output_conf_file: Local filepath to the `pge_output.yaml` file.
    :param settings_conf_file: Local filepath to the `settings.yaml` file.
    :param extra_met: Extra metadata to include in *each* created dataset.
    :return: the product dataset directories. A DISP-S1 run that produced compressed CSLCs
             also writes a CCSLC-set marker dataset, which is not in the returned list.
    """
    extra_met = extra_met if extra_met else {}

    # Check to see if all expected outputs were generated
    product_dir = os.path.abspath(product_dir)
    pge_outputs_cfg = PGEOutputsConf(pge_output_conf_file).cfg
    pge_config = pge_outputs_cfg[pge_name]

    products = process_outputs(
        product_dir,
        pge_config["Outputs"],
        ignore_secondaries=kwargs.get("ignore_secondaries", False),
    )

    extra_met.update({"tags": ["PGE"]})
    logger.debug(f"{extra_met=}")

    settings = SettingsConf(settings_conf_file).cfg

    # Create the datasets
    created_datasets = set()
    output_types = [PRIMARY_KEY, OPTIONAL_KEY]

    for output_type in output_types:
        for product in products[output_type].keys():
            logger.info(f"Converting {product} to a dataset")

            dataset_dir = extract.extract(
                os.path.join(product_dir, product),
                settings[extract.PRODUCT_TYPES_KEY],
                os.path.join(product_dir, DATASETS_DIR_NAME),
                extra_met=extra_met,
            )

            hashcheck = products[output_type][product].get("hashcheck", False)

            if hashcheck:
                hash_algo = products[output_type][product].get("hash_algo", DEFAULT_HASH_ALGO)
                create_dataset_checksums(os.path.join(dataset_dir, product), hash_algo)

            created_datasets.add(dataset_dir)

    for dataset_dir in created_datasets:
        logger.debug(f"{dataset_dir=}")

        dataset_id = PurePath(dataset_dir).name

        # Merge all created .met.json files into a single one for use with accountability reporting
        combined_file_size, dataset_met_json = merge_dataset_met_json(dataset_dir, extra_met)

        for met_json_file in glob.iglob(os.path.join(dataset_dir, '*.met.json')):
            # Remove the individual .met.json files after they've been merged
            os.unlink(met_json_file)

        # Rename RunConfig to its dataset
        if rc_file:
            renamed_rc_file = os.path.join(dataset_dir, f"{os.path.basename(dataset_dir)}.rc.yaml")
            logger.info(f"Copying RunConfig file to {renamed_rc_file}")
            shutil.copyfile(rc_file, renamed_rc_file)

        # Ensure ancillary PGE outputs are copied into each individual dataset
        for secondary_product in products[SECONDARY_KEY].keys():
            source = os.path.join(product_dir, secondary_product)
            target = os.path.join(dataset_dir, secondary_product)
            logger.info(f"Copying {source} to {target}")
            shutil.copy(source, target)

            hashcheck = products[SECONDARY_KEY][secondary_product].get("hashcheck", False)

            if hashcheck:
                hash_algo = products[SECONDARY_KEY][secondary_product].get("hash_algo", DEFAULT_HASH_ALGO)
                create_dataset_checksums(target, hash_algo)

        # Add fields to the top-level of the .met.json file
        dataset_met_json["FileSize"] = combined_file_size
        dataset_met_json["FileName"] = dataset_id
        dataset_met_json["id"] = dataset_id

        # Filename-derived fields that select a CSLC by burst and sensing time belong at
        # the top level, where catalog-ingest and compressed-CSLC datasets carry them.
        if pge_name == "L2_CSLC_S1":
            promote_file_metadata(dataset_met_json, CSLC_PROMOTED_KEYS)
        elif pge_name == "L2_CSLC_S1_STATIC":
            promote_file_metadata(dataset_met_json, CSLC_STATIC_PROMOTED_KEYS)

        with open(PurePath(work_dir, "_job.json")) as fp:
            job_json_dict = json.load(fp)

        with open(PurePath(work_dir, "datasets.json")) as fp:
            datasets_json_dict = json.load(fp)

        logger.info(f"Detected {pge_name} for publishing. Creating {pge_name} PGE-specific entries.")
        product_metadata: dict = kwargs["product_metadata"]

        # TODO: Can't we just use pge_name here?
        output_dataset_type = job_json_dict["params"]["wf_name"]

        if output_dataset_type == 'Product_Update':
            output_dataset_type = pge_name

        # 1. Setup metadata from utils
        publish_bucket = datasets_json_util.find_s3_bucket(datasets_json_dict, output_dataset_type)
        publish_region = datasets_json_util.find_region(datasets_json_dict, output_dataset_type)
        pge_shortname = pge_name[3:]  # Strip the product level (L2_, L3_, etc...) to derive the shortname

        # 2. Process each file
        updated_urls = []
        updated_s3_paths = []
        for file in dataset_met_json["Files"]:
            # Matches the FIRST occurrence of _YYYYMMDD followed by T
            match = re.search(r'_(\d{4})(\d{2})(\d{2})T', file["FileName"])
    
            if match:
                acq_year, acq_month, acq_day = match.groups()
            else:
                acq_year, acq_month, acq_day = "unk", "unk", "unk"

            # Define the date part of the path
            date_path = f"{acq_year}/{acq_month}/{acq_day}"

            # 3. Construct the paths including /year/month/day/ before the id
            # May need to handle differently for DISP-S1 and CCSLCs???
            updated_urls.append(
                f'https://{publish_bucket}.s3.{publish_region}.amazonaws.com'
                f'/products/{pge_shortname}/{date_path}/{file["id"]}/{file["FileName"]}'
            )
            updated_s3_paths.append(
                f's3://{publish_bucket}/products/{pge_shortname}/{date_path}/{file["id"]}/{file["FileName"]}'
            )

        # 4. Update the original dictionary
        dataset_met_json["product_urls"] = updated_urls
        dataset_met_json["product_s3_paths"] = updated_s3_paths

        # TODO: Determine if this loop should be skipped for update job or if just the pge specific stuff
        if job_json_dict["params"]["wf_name"] != 'Product_Update':
            # PGE-specific metadata fields for inclusion into ElasticSearch should be defined here
            if pge_name == "L3_DSWx_HLS":
                dataset_met_json["input_granule_id"] = str(PurePath(product_metadata["id"]))  # strip band from ID to get granule ID
            elif pge_name in ("L2_CSLC_S1", "L2_CSLC_S1_STATIC", "L2_RTC_S1", "L2_RTC_S1_STATIC"):
                dataset_met_json["input_granule_id"] = product_metadata["id"]
                dataset_met_json["orbit_file"] = PurePath(extra_met["runconfig"]["localize"][0]).name

                # The static layer products are not tied to an acquisition, so their files
                # carry a validity timestamp instead. Promote whichever one they provide.
                promote_file_metadata(dataset_met_json, ("acquisition_ts",))

                if pge_name in {"L2_CSLC_S1", "L2_RTC_S1"}:
                    iso_xml_path = one([
                        Path(iso_xml_path).absolute()
                        for iso_xml_path in search_for_iso_xml_file(dataset_dir)
                    ])

                    # When running PGE simulation mode the iso xml product will be fake,
                    # so we need to handle that accordingly here
                    try:
                        iso_xml = iso_xml_reader.read_iso_xml_as_dict(iso_xml_path)
                    except Exception as err:
                        if settings.get('PGE_SIMULATION_MODE'):
                            logger.warning('Skipping ISO metadata extraction because we are in sim mode')
                            iso_xml = None
                        else:
                            logger.error(f'Failed to parse ISO xml file {iso_xml_path}, reason: {str(err)}')
                            raise ValueError(f'Failed to parse ISO xml file {iso_xml_path}') from err

                    if iso_xml:
                        extents = iso_xml_reader.get_extents(iso_xml)
                        bounding_geojson = iso_xml_reader.get_bounding_polygon_as_geojson(extents)

                        dataset_json_path = os.path.join(dataset_dir, f"{dataset_id}.dataset.json")

                        with open(dataset_json_path) as fp:
                            dataset_metadata = json.load(fp)

                        dataset_metadata[pm.LOCATION] = bounding_geojson

                        with open(dataset_json_path, 'w') as fp:
                            json.dump(dataset_metadata, fp, indent=2)

                        attributes = iso_xml_reader.get_additional_attributes_as_dict(
                            iso_xml_reader.get_additional_attributes(iso_xml)
                        )

                        if pge_name == 'L2_RTC_S1':
                            dataset_met_json['polarizations'] = json.loads(
                                iso_xml_reader.get_additional_attribute_from_additional_attributes(
                                    attributes, 'ListOfPolarizations'
                                )
                            )

                            sample_file = first(dataset_met_json["Files"])

                            dataset_met_json['granule_id'] = dataset_id
                            dataset_met_json['burst_id'] = sample_file['burst_id']
                            dataset_met_json['acquisition_timestamp'] = parse(
                                sample_file['acquisition_ts']
                            ).replace(tzinfo=timezone.utc).isoformat()
                            dataset_met_json['revision_timestamp'] = parse(
                                sample_file['creation_ts']
                            ).replace(tzinfo=timezone.utc).isoformat()
                            dataset_met_json['sensor'] = sample_file['sensor']
                            # dataset_met_json['product_version'] = sample_file['']
                            dataset_met_json['acquisition_cycle'] = determine_acquisition_cycle_for_rtc_granule(
                                dataset_id
                            )
                        else:
                            dataset_met_json['polarization'] = (
                                iso_xml_reader.get_additional_attribute_from_additional_attributes(
                                    attributes, 'Polarization'
                                )
                            )
            elif pge_name == "L3_DSWx_S1":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
                dataset_met_json["mgrs_set_id"] = product_metadata["mgrs_set_id"]

                iso_xml_path = one([
                    Path(iso_xml_path).absolute()
                    for iso_xml_path in search_for_iso_xml_file(dataset_dir)
                ])

                # When running PGE simulation mode the iso xml product will be fake,
                # so we need to handle that accordingly here
                try:
                    iso_xml = iso_xml_reader.read_iso_xml_as_dict(iso_xml_path)
                except Exception as err:
                    logger.warning(f'Failed to parse ISO xml file {iso_xml_path}, reason: {str(err)}')
                    logger.warning('Not including additional DSWx-S1 metadata in .met.json file')
                    iso_xml = None

                if iso_xml:
                    extents = iso_xml_reader.get_extents(iso_xml)
                    tile_id_extent = iso_xml_reader.get_tile_id_extent(extents)
                    tile_id = iso_xml_reader.get_tile_id(tile_id_extent)
                    dataset_met_json["tile_id"] = tile_id

                    additional_attributes = iso_xml_reader.get_additional_attributes(iso_xml)
                    additional_attributes = iso_xml_reader.get_additional_attributes_as_dict(additional_attributes)

                    rtc_sensing_start_time = iso_xml_reader.get_rtc_sensing_start_time_from_additional_attributes(additional_attributes)
                    dataset_met_json["rtc_sensing_start_time"] = rtc_sensing_start_time

                    rtc_sensing_end_time = iso_xml_reader.get_rtc_sensing_end_time_from_additional_attributes(additional_attributes)
                    dataset_met_json["rtc_sensing_end_time"] = rtc_sensing_end_time

                    rtc_input_list = iso_xml_reader.get_rtc_input_list_from_additional_attributes(additional_attributes)
                    rtc_input_list = json.loads(rtc_input_list.replace("'", '"'))
                    rtc_input_list = sorted(rtc_input_list)
                    dataset_met_json["rtc_input_list"] = rtc_input_list
            elif pge_name == "L3_DISP_S1":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
                dataset_met_json["frame_id"] = product_metadata["frame_id"]
                dataset_met_json["acquisition_cycle"] = product_metadata["acquisition_cycle"]

                # For Compressed CSLC products, ccslc_m_index which is made of the burst_id and acquisition time index
                # id looks like this: OPERA_L2_COMPRESSED-CSLC-S1_T042-088905-IW1_20221119T000000Z_20221119T000000Z_20221213T000000Z_20240423T171251Z_VV_v0.1
                if "OPERA_L2_COMPRESSED-CSLC-S1" in dataset_met_json["id"]:
                    decorate_compressed_cslc(dataset_met_json)

                    # Compressed CSLC files are published to the LTS bucket, so we need to overwrite the default publish URLs here
                    publish_bucket = datasets_json_util.find_s3_bucket(datasets_json_dict, dataset_type="L2_CSLC_S1_COMPRESSED")
                    publish_region = datasets_json_util.find_region(datasets_json_dict, dataset_type="L2_CSLC_S1_COMPRESSED")
                    pge_shortname = "CSLC_S1_COMPRESSED"

                    dataset_met_json["product_urls"] = [
                        f'https://{publish_bucket}.s3.{publish_region}.amazonaws.com'
                        f'/products/{pge_shortname}/{file["id"]}/{file["FileName"]}'
                        for file in dataset_met_json["Files"]
                    ]
                    dataset_met_json["product_s3_paths"] = [
                        f's3://{publish_bucket}'
                        f'/products/{pge_shortname}/{file["id"]}/{file["FileName"]}'
                        for file in dataset_met_json["Files"]
                    ]

                if "OPERA_L3_DISP-S1" in dataset_met_json["id"]:
                    publish_bucket = datasets_json_util.find_s3_bucket(datasets_json_dict, dataset_type="L3_DISP_S1")
                    publish_region = datasets_json_util.find_region(datasets_json_dict, dataset_type="L3_DISP_S1")
                    pge_shortname = pge_name[3:]

                    updated_urls = []
                    updated_s3_paths = []

                    # 2. Process each file to extract the frame_id and construct paths
                    for file in dataset_met_json["Files"]:
                        filename = file["FileName"]
    
                        # Extract the Frame ID (looks for 'F' followed by 5 digits)
                        frame_match = re.search(r'_(F\d{5})_', filename)
                        frame_id = frame_match.group(1) if frame_match else "unk"

                        # Construct the path logic: frame_id right before the dataset ID
                        path_suffix = f"{frame_id}/{file['id']}/{filename}"

                    # 3. Append to our lists
                    updated_urls.append(
                        f"https://{publish_bucket}.s3.{publish_region}://{pge_shortname}/{path_suffix}"
                    )
                    updated_s3_paths.append(
                        f"s3://{publish_bucket}/products/{pge_shortname}/{path_suffix}"
                    )

                    # 4. Update the dictionary with the new lists
                    dataset_met_json["product_urls"] = updated_urls
                    dataset_met_json["product_s3_paths"] = updated_s3_paths
                   
            elif pge_name == "L3_DISP_S1_STATIC":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
            elif pge_name == "L3_DSWx_NI":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
                dataset_met_json["mgrs_set_id"] = product_metadata["mgrs_set_id"]

                iso_xml_path = one([
                    Path(iso_xml_path).absolute()
                    for iso_xml_path in search_for_iso_xml_file(dataset_dir)
                ])

                # When running PGE simulation mode the iso xml product will be fake,
                # so we need to handle that accordingly here
                try:
                    iso_xml = iso_xml_reader.read_iso_xml_as_dict(iso_xml_path)
                except Exception as err:
                    logger.warning(f'Failed to parse ISO xml file {iso_xml_path}, reason: {str(err)}')
                    logger.warning('Not including additional DSWx-S1 metadata in .met.json file')
                    iso_xml = None

                if iso_xml:
                    extents = iso_xml_reader.get_extents(iso_xml)
                    tile_id_extent = iso_xml_reader.get_tile_id_extent(extents)
                    tile_id = iso_xml_reader.get_tile_id(tile_id_extent)
                    dataset_met_json["tile_id"] = tile_id

                    additional_attributes = iso_xml_reader.get_additional_attributes(iso_xml)
                    additional_attributes = iso_xml_reader.get_additional_attributes_as_dict(additional_attributes)

                    gcov_sensing_start_time = iso_xml_reader.get_additional_attribute_from_additional_attributes(
                        additional_attributes, name='ZeroDopplerStartTime'
                    )
                    dataset_met_json["gcov_sensing_start_time"] = gcov_sensing_start_time

                    gcov_sensing_end_time = iso_xml_reader.get_additional_attribute_from_additional_attributes(
                        additional_attributes, name='ZeroDopplerEndTime'
                    )
                    dataset_met_json["gcov_sensing_end_time"] = gcov_sensing_end_time

                    gcov_input_list = iso_xml_reader.get_additional_attribute_from_additional_attributes(
                        additional_attributes, name='InputList'
                    )
                    gcov_input_list = json.loads(gcov_input_list.replace("'", '"'))

                    tracks = set(
                        int(trk.strip()) for trk in
                        iso_xml_reader.get_additional_attribute_from_additional_attributes(
                            additional_attributes, name='TrackNumber'
                        ).strip('{}').split(',')
                    )
                    frames = set(
                        int(frm.strip()) for frm in
                        iso_xml_reader.get_additional_attribute_from_additional_attributes(
                            additional_attributes, name='FrameNumber'
                        ).strip('{}').split(',')
                    )

                    from data_subscriber.gcov.gcov_granule_util import extract_track_id, extract_frame_id

                    covering_gcov_input_list = [
                        gcov for gcov in gcov_input_list if (
                            extract_track_id(gcov) in tracks and
                            extract_frame_id(gcov) in frames
                        )
                    ]

                    dataset_met_json["gcov_input_list"] = covering_gcov_input_list
            elif pge_name == "L3_DIST_S1":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
                dataset_met_json["mgrs_tile_id"] = product_metadata["mgrs_tile_id"]
            elif pge_name == "L4_TROPO":
                dataset_met_json["input_granule_id"] = product_metadata["id"]
            if product_metadata.get("ProductReceivedTime"):
                dataset_met_json["InputProductReceivedTime"] = product_metadata["ProductReceivedTime"]

            # dataset_met_json["pcm_version"] = job_json_util.get_pcm_version(job_json_dict)

            catalog_metadata_files = search_for_catalog_json_file(product_dir)

            if len(catalog_metadata_files) != 1:
                raise RuntimeError(
                    f"Unexpected number of catalog.json files detected. "
                    f"Expected 1, got {len(catalog_metadata_files)} ({list(catalog_metadata_files)})."
                )

            catalog_metadata_file = catalog_metadata_files[0]

            with open(catalog_metadata_file) as fp:
                dataset_catalog_dict = json.load(fp)
                dataset_met_json["pge_version"] = dataset_catalog_dict["PGE_Version"]
                dataset_met_json["sas_version"] = dataset_catalog_dict["SAS_Version"]
        else:
            dataset_met_json["updated_product"] = True

        dataset_met_json["pcm_version"] = job_json_util.get_pcm_version(job_json_dict)

        collection_name, product_version = get_collection_info(dataset_id, settings)

        dataset_met_json["CollectionName"] = collection_name
        dataset_met_json["ProductVersion"] = product_version

        logger.info(f"Setting CollectionName {collection_name} for DAAC delivery.")

        dataset_met_json.update(deepcopy(extra_met))
        dataset_met_json_path = os.path.join(dataset_dir, f"{dataset_id}.met.json")

        if job_json_dict["params"]["wf_name"] != 'Product_Update':
            # Get rid of bunch of data that we don't care about but takes up a lot of space
            logger.info(f"Removing superfluous data from {pge_name} metadata")
            scrub_dataset_met(dataset_met_json)
            if 'lineage' in dataset_met_json:
                dataset_met_simplify_lineage(dataset_met_json)

        logger.info(f"Creating combined dataset metadata file {dataset_met_json_path}")
        with open(dataset_met_json_path, 'w') as outfile:
            json.dump(dataset_met_json, outfile, indent=2)

    ccslc_ids = [PurePath(d).name for d in created_datasets if is_ccslc_id(PurePath(d).name)]
    if pge_name == "L3_DISP_S1" and ccslc_ids and job_json_dict["params"]["wf_name"] != 'Product_Update':
        # The k-cycle evaluator rule fires once per set on this marker rather than once
        # per CCSLC. Its id sorts after every product id, so HySDS publishes it last.
        product_metadata = kwargs["product_metadata"]
        create_ccslc_set_dataset(
            os.path.join(product_dir, DATASETS_DIR_NAME),
            frame_id=product_metadata["frame_id"],
            ccslc_ids=ccslc_ids,
            ksc_id=product_metadata.get("id"),
            sensing_date=product_metadata.get("sensing_date"),
        )
    elif pge_name == "L2_RTC_S1":
        rtc_ids = [PurePath(d).name for d in created_datasets if PurePath(d).name.startswith('OPERA_L2_RTC-S1_')]
        product_metadata = kwargs["product_metadata"]
        create_rtc_batch_dataset(
            os.path.join(product_dir, DATASETS_DIR_NAME),
            rtc_ids=rtc_ids,
            sensor=product_metadata['mission_id'],
            processing_mode=product_metadata.get("processing_mode", "unknown"),
            source=product_metadata['id']
        )

    return list(created_datasets)


def scrub_dataset_met(dataset_met):
    """Purge highly duplicated fields from dataset met"""
    def _del_if_exists(d: dict, k):
        if k in d:
            del d[k]

    if 'runconfig' in dataset_met:
        # This list is the same as lineage so no point in duplicatingq
        _del_if_exists(dataset_met['runconfig'], 'localize')
        # This list is the same as lineage so no point in duplicating
        _del_if_exists(dataset_met["runconfig"]["input_file_group"], 'input_file_paths')

    for file in dataset_met["Files"]:
        logger.info("Removing runconfig and lineage from each file")
        # Runconfig for the entire product is already at metadata level so no point in duplicating for each file
        _del_if_exists(file, 'runconfig')
        # Lineage for the entire product is already at metadata level so no point in duplicating for each file
        _del_if_exists(file, 'lineage')

    return dataset_met


def dataset_met_simplify_lineage(dataset_met):
    logger.info("Reducing lineage string size by truncating basepath of lineage entries")
    logger.info("dataset_met_json keys: " + str(dataset_met.keys()))
    if len(dataset_met["lineage"]) > 1:
        lineage_basepath = os.path.commonpath(dataset_met["lineage"])
        if not lineage_basepath.endswith('/'):
            lineage_basepath += '/'
        dataset_met["lineage_basepath"] = lineage_basepath
        lineage_arr = []
        for l in dataset_met["lineage"]:
            lineage_arr.append(l.removeprefix(lineage_basepath))
        dataset_met["lineage"] = lineage_arr

    return dataset_met


def get_collection_info(dataset_id: str, settings: dict):
    """Returns the appropriate collection name and version for the provided dataset ID"""

    if "dswx-hls" in dataset_id.lower():
        collection_name = settings.get("DSWX_HLS_COLLECTION_NAME")
        product_version = settings.get("DSWX_HLS_PRODUCT_VERSION")
    elif "cslc-s1" in dataset_id.lower():
        if "static" in dataset_id.lower():
            collection_name = settings.get("CSLC_STATIC_COLLECTION_NAME")
            product_version = settings.get("CSLC_S1_STATIC_PRODUCT_VERSION")
        else:
            collection_name = settings.get("CSLC_COLLECTION_NAME")
            product_version = settings.get("CSLC_S1_PRODUCT_VERSION")
    elif "rtc-s1" in dataset_id.lower():
        if "static" in dataset_id.lower():
            collection_name = settings.get("RTC_STATIC_COLLECTION_NAME")
            product_version = settings.get("RTC_S1_STATIC_PRODUCT_VERSION")
        else:
            collection_name = settings.get("RTC_COLLECTION_NAME")
            product_version = settings.get("RTC_S1_PRODUCT_VERSION")
    elif "dswx-s1" in dataset_id.lower():
        collection_name = settings.get("DSWX_S1_COLLECTION_NAME")
        product_version = settings.get("DSWX_S1_PRODUCT_VERSION")
    elif "disp-s1" in dataset_id.lower():
        if "static" in dataset_id.lower():
            collection_name = settings.get("DISP_S1_STATIC_COLLECTION_NAME")
            product_version = settings.get("DISP_S1_STATIC_PRODUCT_VERSION")
        else:
            collection_name = settings.get("DISP_S1_COLLECTION_NAME")
            product_version = settings.get("DISP_S1_PRODUCT_VERSION")
    elif "disp-ni" in dataset_id.lower():
        collection_name = settings.get("DISP_NI_COLLECTION_NAME")
        product_version = settings.get("DISP_NI_PRODUCT_VERSION")
    elif "dswx-ni" in dataset_id.lower():
        collection_name = settings.get("DSWX_NI_COLLECTION_NAME")
        product_version = settings.get("DSWX_NI_PRODUCT_VERSION")
    elif "dist-s1" in dataset_id.lower() or "dist-alert-s1" in dataset_id.lower():
        collection_name = settings.get("DIST_S1_COLLECTION_NAME")
        product_version = settings.get("DIST_S1_PRODUCT_VERSION")
    elif "tropo" in dataset_id.lower():
        collection_name = settings.get("TROPO_COLLECTION_NAME")
        product_version = settings.get("TROPO_PRODUCT_VERSION")
    elif "cal-disp" in dataset_id.lower():
        collection_name = settings.get("CAL_DISP_COLLECTION_NAME")
        product_version = settings.get("CAL_DISP_PRODUCT_VERSION")
    else:
        collection_name = "Unknown"
        product_version = "Unknown"

    return collection_name, product_version


def merge_dataset_met_json(datasets_parent_dir: str, extra_met: dict) -> Tuple[int, dict]:
    """Merges all the dataset *.met.json metadata into a single dataset metadata dict that can be subsequently saved as *.met.json.
    Returns a tuple of the combined product file sizes and the merged dataset metadata dict.

    :param datasets_parent_dir: the ancestral parent directory of all *.met.json filepaths that should be merged.
    :param extra_met: extra product metadata. This is removed from the dict and added to the dataset metadata.
                      This dict is updated with additional properties from the source dataset *.met.json files.
                      Such properties are prevented from appearing in the merged metadata to prevent duplication.
    """
    dataset_met_json = {"Files": []}
    combined_file_size = 0
    for met_json_file in search_for_met_json_file(datasets_parent_dir):
        with open(met_json_file, 'r') as infile:
            met_json = json.load(infile)
            combined_file_size += int(met_json["FileSize"])

            # Extract a copy of the "Product*" key/values to include at the top level
            # They should be the same values for each file in the dataset
            product_keys = list(filter(lambda key: key.startswith("Product") or key == "dataset_version", met_json.keys()))

            for product_key in product_keys:
                extra_met[product_key] = met_json[product_key]
                met_json.pop(product_key)

            dataset_met_json["Files"].append(met_json)

    return combined_file_size, dataset_met_json


def get_patterns(pattern_obj_array):
    patterns = {}

    for pattern_obj in pattern_obj_array:
        hashcheck = False

        if "regex" in pattern_obj:
            if "verify" in pattern_obj:
                hashcheck = pattern_obj["verify"]

            if "hash" in pattern_obj:
                hash_algo = pattern_obj["hash"]
            else:
                hash_algo = DEFAULT_HASH_ALGO

            patterns[pattern_obj["regex"]] = {
                "hashcheck": hashcheck,
                "hash_algo": hash_algo,
            }

    return patterns


def process_outputs(product_dir, expected_outputs, ignore_secondaries=False):
    output_files = os.listdir(product_dir)
    products = {PRIMARY_KEY: {}, SECONDARY_KEY: {}, OPTIONAL_KEY: {}}

    primary_patterns = get_patterns(expected_outputs[PRIMARY_KEY])
    secondary_patterns = get_patterns(expected_outputs[SECONDARY_KEY])
    optional_patterns = get_patterns(expected_outputs[OPTIONAL_KEY])

    for pattern in list(primary_patterns.keys()) + list(secondary_patterns.keys()):
        found_it = False

        for output_file in output_files:
            match = pattern.search(output_file)
            if match:
                found_it = True
                logger.info(
                    f"Found file {output_file} with regex pattern {pattern.pattern}"
                )
                if pattern in primary_patterns.keys():
                    products[PRIMARY_KEY][output_file] = primary_patterns[pattern]
                else:
                    products[SECONDARY_KEY][output_file] = secondary_patterns[pattern]

        if not found_it and (pattern in primary_patterns.keys() or not ignore_secondaries):
            raise IOError(
                f"Could not find expected output product with the pattern '{pattern.pattern}'"
            )

    for pattern in optional_patterns.keys():
        for output_file in output_files:
            match = pattern.search(output_file)
            if match:
                logger.info(
                    f"Found optional file {output_file} with regex pattern {pattern.pattern}"
                )
                products[OPTIONAL_KEY][output_file] = optional_patterns[pattern]

    return products


def search_for_iso_xml_file(dataset_dir):
    return glob.iglob(os.path.join(dataset_dir, "**/*.iso.xml"), recursive=True)


def search_for_catalog_json_file(product_dir):
    return glob.glob(os.path.join(product_dir, "*.catalog.json"))


def search_for_met_json_file(datasets_parent_dir):
    return glob.iglob(os.path.join(datasets_parent_dir, '**/*.met.json'), recursive=True)

def decorate_compressed_cslc(dataset_met_json):
    ccslc_file = dataset_met_json["Files"][0] # There should only be one file in the dataset, so we can just grab the first one
    dataset_met_json["burst_id"] = ccslc_file["burst_id"]
    dataset_met_json["ccslc_m_index"] = build_ccslc_m_index(ccslc_file["burst_id"], str(dataset_met_json["acquisition_cycle"]))


# Filename-derived fields the L2_CSLC_S1 and L2_CSLC_S1_STATIC patterns capture for every
# published file of a dataset. They are identical across the files of one dataset, and the
# consumers that select CSLCs by burst and sensing time (the DISP-S1 cycle evaluator, the
# superseded-granule purge, the static-layer lookup) read them at the top level of the
# dataset metadata.
# The product version is not listed: the extractor records it as dataset_version, which the
# merge already carries at the top level.
CSLC_PROMOTED_KEYS = ("burst_id", "acquisition_ts", "sensor", "pol")
CSLC_STATIC_PROMOTED_KEYS = ("burst_id", "validity_ts", "sensor")


def promote_file_metadata(dataset_met_json, keys):
    """Copy per-file metadata that is constant across a dataset's files to the top level.

    A key already present at the top level is left alone. A key whose value differs
    between files is not promoted, so a wrong value is never guessed.

    :param dataset_met_json: merged dataset metadata carrying a "Files" list.
    :param keys: the per-file keys to promote.
    :return: the keys that were promoted.
    """
    files = dataset_met_json.get("Files") or []
    promoted = []

    for key in keys:
        if key in dataset_met_json:
            continue

        values = [file_met[key] for file_met in files if key in file_met]

        if not values:
            continue

        if any(value != values[0] for value in values[1:]):
            logger.warning(f"Not promoting {key} to the dataset metadata: its files disagree ({values})")
            continue

        dataset_met_json[key] = values[0]
        promoted.append(key)

    if promoted:
        logger.info(f"Promoted per-file metadata to the dataset metadata: {promoted}")

    return promoted

def main():
    """
    Main entry point
    """
    work_dir = sys.argv[1]
    product_dir = sys.argv[2]
    product_type = sys.argv[3]
    rc_file = None
    if len(sys.argv) == 5:
        rc_file = sys.argv[4]

    '''from util import pge_util
    from util.ctx_util import JobContext
    jc = JobContext(PurePath(work_dir, "_context.json"))
    job_json_dict = jc.ctx
    product_metadata = pge_util.get_product_metadata(job_json_dict)
    convert(work_dir, product_dir, product_type, rc_file, product_metadata=product_metadata)'''

    convert(work_dir, product_dir, product_type, rc_file)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError:
        sys.exit(1)
    except Exception:
        logger.error(traceback.format_exc())
        sys.exit(1)

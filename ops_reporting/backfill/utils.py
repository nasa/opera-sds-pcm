from importlib.util import find_spec
from io import StringIO
from typing import Generator
from urllib.parse import urlparse

import boto3

_S3 = None
_DATA_SUBSCRIBER_SCRIPT_PATH = None


def get_data_subscriber_script_path() -> str:
    global _DATA_SUBSCRIBER_SCRIPT_PATH
    if _DATA_SUBSCRIBER_SCRIPT_PATH is None:
        _DATA_SUBSCRIBER_SCRIPT_PATH = find_spec('data_subscriber.daac_data_subscriber').origin
    return _DATA_SUBSCRIBER_SCRIPT_PATH


def get_s3_client():
    global _S3
    if _S3 is None:
        _S3 = boto3.client('s3')

    return _S3


def get_s3_object(s3_url: str) -> bytes:
    s3_url = urlparse(s3_url)

    if s3_url.scheme != 's3':
        raise ValueError('Invalid S3 URL')

    bucket = s3_url.netloc
    key = s3_url.path.lstrip('/')

    client = get_s3_client()

    return client.get_object(Bucket=bucket, Key=key)['Body'].read()


def s3_text_lines(s3_url: str) -> Generator[str, None, None]:
    buf = StringIO(get_s3_object(s3_url).decode())

    for line in buf.readlines():
        yield line.strip()


def get_dataset_base_url(dataset_urls: list[str]) -> str:
    dataset_s3_bucket = None
    dataset_s3_prefix = None

    for ds_url in dataset_urls:
        ds_url = urlparse(ds_url)
        if ds_url.scheme == 's3':
            if 'amazonaws.com' in ds_url.netloc:
                path = ds_url.path.lstrip('/')
                dataset_s3_bucket, dataset_s3_prefix = path.split('/', maxsplit=1)
            else:
                dataset_s3_bucket = ds_url.netloc
                dataset_s3_prefix = ds_url.path.lstrip('/')
            break

    if dataset_s3_bucket is None or dataset_s3_prefix is None:
        raise Exception('Could not find dataset s3 bucket and dataset s3 prefix')

    return f's3://{dataset_s3_bucket}/{dataset_s3_prefix}'

#!/usr/bin/env python
"""Assert what DISP-NI forward processing did for one frame of the smoke test.

make_smoke_inputs.py --forward writes a plan: for each date the frame's forward state configs should cover, whether
its job fires, whether it saves a compressed GSLC, which dates its window holds, and how many GSLCs and
compressed GSLCs its job is given. This polls until every state config is as planned (or the time is up), then
reports each check:

  - the state config of each date: complete and final exactly when the job should fire, superseded only when
    the plan says so, the planned window, compressed GSLCs and save_compressed_slc, and whether the CBDB left
    the date out
  - for each date that fires, from the job's own .catalog.json: the GSLCs and compressed GSLCs it was given are
    the planned number, no GSLC is dated on a compressed GSLC's last date (the overlap the precondition drops), and it got
    either no GUNWs or one fewer than its GSLCs, which is what the PGE accepts

The frame's product and compressed GSLC counts are checked by check_datasets_file.py (the plan's f<frame>_forward
dataset counts).

Writes SUCCESS/ERROR lines in the format check_datasets_file.py uses, so check_pcm.py can assert on the result.
"""

import argparse
import json
import logging
import re
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger("disp_ni_forward")

STATE_CONFIG_INDEX = "grq_*_disp_ni-kcycle-state-config*"
L3_INDEX = "grq_*_l3_disp_ni-*"
GSLC_NAME = re.compile(r"^NISAR_L2_PR_GSLC_.*_(\d{8})T\d{6}_\d{8}T\d{6}_")
COMPRESSED_NAME = re.compile(r"^OPERA_L2_COMPRESSED-GSLC-NI_\d{4}_\d{5}_[A-Z]{2}_\d{8}T\d{6}Z_\d{8}T\d{6}Z_(\d{8})T")
PRODUCT_SECONDARY_DATE = re.compile(r"_\d{8}T\d{6}Z_(\d{8})T\d{6}Z_v\d+\.\d+_")


class Report:
    def __init__(self, path):
        self.path = path
        self.lines = []
        self.errors = 0

    def success(self, message):
        logger.info(message)
        self.lines.append(f"SUCCESS: {message}")

    def error(self, message):
        logger.error(message)
        self.lines.append(f"ERROR: {message}")
        self.errors += 1

    def check(self, condition, success, error):
        (self.success if condition else self.error)(success if condition else error)
        return condition

    def write(self):
        with open(self.path, "w") as f:
            f.write("\n".join(self.lines) + "\n")


def fires(meta) -> bool:
    return bool(meta and meta.get("is_complete") and meta.get("compressed_gslc_final") and not meta.get("superseded_by"))


def state_config_as_planned(meta, expected) -> bool:
    """Whether the state config is where the plan says it ends up. Used to know when to stop waiting."""
    return bool(meta and fires(meta) == expected["fires"]
                and bool(meta.get("superseded_by")) == bool(expected["superseded"]))


def check_state_config(report, date, meta, expected):
    """The state config of one date against the plan."""
    if not report.check(meta is not None, f"{date}: a state config exists", f"{date}: no state config"):
        return

    if expected["fires"]:
        happens, should = "fires", "fire"
    elif expected["superseded"]:
        happens, should = f"is superseded by {expected['superseded']}", f"be superseded by {expected['superseded']}"
    else:
        happens, should = "stays incomplete", "stay incomplete"
    report.check(fires(meta) == expected["fires"] and meta.get("superseded_by") == expected["superseded"],
                 f"{date}: the state config {happens}",
                 f"{date}: expected the state config to {should}, but is_complete={meta.get('is_complete')}, "
                 f"compressed_gslc_final={meta.get('compressed_gslc_final')}, superseded_by={meta.get('superseded_by')}, "
                 f"reason: {meta.get('completeness_reason')}")
    report.check(meta.get("window_sensing_dates") == expected["window"],
                 f"{date}: its window is {expected['window'][0]}..{expected['window'][-1]}" if expected["window"]
                 else f"{date}: its window is empty",
                 f"{date}: window {meta.get('window_sensing_dates')} is not the planned {expected['window']}")
    report.check(meta.get("dates_complete") == expected["dates_complete"],
                 f"{date}: {expected['dates_complete']} of its window's dates have a GSLC",
                 f"{date}: {meta.get('dates_complete')} dates have a GSLC, expected {expected['dates_complete']}")
    report.check(bool(meta.get("save_compressed_slc")) == expected["save"],
                 f"{date}: save_compressed_slc is {expected['save']}",
                 f"{date}: save_compressed_slc is {meta.get('save_compressed_slc')}, expected {expected['save']}")
    report.check(bool(meta.get("db_excluded")) == expected["db_excluded"],
                 f"{date}: db_excluded is {expected['db_excluded']}",
                 f"{date}: db_excluded is {meta.get('db_excluded')}, expected {expected['db_excluded']}")
    if expected["is_complete"]:
        report.check(len(meta.get("compressed_gslc_ids") or []) == expected["n_compressed"],
                     f"{date}: it uses {expected['n_compressed']} compressed GSLCs",
                     f"{date}: it uses {len(meta.get('compressed_gslc_ids') or [])} compressed GSLCs, "
                     f"expected {expected['n_compressed']}")


def check_job_inputs(report, date, catalog, expected):
    """What a fired job was given, from its catalog.json, against the plan."""
    inputs = catalog.get("Input_Files", [])
    gslcs = [name for name in inputs if GSLC_NAME.match(name)]
    compressed = [name for name in inputs if COMPRESSED_NAME.match(name)]
    gunws = [name for name in catalog.get("Ancillary_Files", []) if "GUNW" in name]

    report.check(len(gslcs) == expected["n_gslc_in"], f"{date}: its job was given {expected['n_gslc_in']} GSLCs",
                 f"{date}: its job was given {len(gslcs)} GSLCs, expected {expected['n_gslc_in']}")
    report.check(len(compressed) == expected["n_compressed"],
                 f"{date}: its job was given {expected['n_compressed']} compressed GSLCs",
                 f"{date}: its job was given {len(compressed)} compressed GSLCs, expected {expected['n_compressed']}")

    overlap = [name for name in gslcs if GSLC_NAME.match(name).group(1) in expected["compressed_last_dates"]]
    report.check(not overlap, f"{date}: no GSLC it was given is dated on a compressed GSLC's last date",
                 f"{date}: its job was given the overlapping GSLC {overlap}")
    report.check(len(gunws) in (0, max(len(gslcs) - 1, 0)),
                 f"{date}: its job got {len(gunws)} GUNWs for {len(gslcs)} GSLCs",
                 f"{date}: its job got {len(gunws)} GUNWs for {len(gslcs)} GSLCs: none, or one fewer, is what the PGE takes")


def fetch_state_configs(eu, frame_id, k, m) -> dict:
    hits = eu.query(index=STATE_CONFIG_INDEX, body={"query": {"bool": {"must": [
        {"term": {"metadata.frame_id": int(frame_id)}}, {"term": {"metadata.k": k}}, {"term": {"metadata.m": m}}]}},
        "size": 1000}) or []
    return {hit["_source"]["metadata"]["sensing_date"]: hit["_source"]["metadata"] for hit in hits}


def published_products(eu, frame_id) -> dict:
    """The frame's L3_DISP_NI hits in GRQ by the YYYYMMDD date their secondary pass is on."""
    hits = eu.query(index=L3_INDEX, body={"query": {"term": {"metadata.frame_id": int(frame_id)}}, "size": 1000}) or []
    products = {}
    for hit in hits:
        match = PRODUCT_SECONDARY_DATE.search(hit["_id"])
        if match:
            products[match.group(1)] = hit
    return products


def find_product(eu, frame_id, date):
    """The L3_DISP_NI hit whose secondary date is this YYYYMMDD date, or None."""
    return published_products(eu, frame_id).get(date)


def product_folder(product) -> tuple[str, str] | None:
    """(bucket, prefix) of the S3 folder the product's files were published to, or None.

    Taken from the dataset's s3 url (datasets.json: products/DISP_NI/<frame>/<id>). The product_s3_paths in its
    metadata are not used: product2dataset gives them a year/month/day folder the files are not in."""
    for url in product["_source"].get("urls", []):
        if url.startswith("s3://"):
            # s3://<endpoint>:80/<bucket>/products/DISP_NI/<frame>/<id>
            bucket, _, prefix = url.removeprefix("s3://").partition("/")[2].partition("/")
            return bucket, prefix.rstrip("/") + "/"
    return None


def fetch_catalog(s3, product) -> dict | None:
    """The product's catalog.json: a secondary file published with every product of the job."""
    folder = product_folder(product)
    if folder is None:
        return None

    bucket, prefix = folder
    listing = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    key = next((item["Key"] for item in listing if item["Key"].endswith(".catalog.json")), None)
    if key is None:
        return None
    return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", required=True, help="the forward plan make_smoke_inputs.py --forward wrote")
    parser.add_argument("--frame-id", type=int, required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--timeout-mins", type=int, default=60)
    args = parser.parse_args()

    import boto3
    from opera_commons.es_connection import get_grq_es

    with open(args.plan) as f:
        plan = json.load(f)
    frame_plan = plan["frames"][str(args.frame_id)]
    expected = frame_plan["expected"]
    k, m = plan["k"], plan["m"]

    eu = get_grq_es(logger)
    report = Report(args.out)

    # A state config fires well before its job has published the product, so wait for the products too
    deadline = time.monotonic() + args.timeout_mins * 60
    while True:
        state_configs = fetch_state_configs(eu, args.frame_id, k, m)
        products = published_products(eu, args.frame_id)
        if (all(state_config_as_planned(state_configs.get(date), exp) for date, exp in expected.items())
                and all(date in products for date, exp in expected.items() if exp["fires"])):
            break
        if time.monotonic() >= deadline:
            logger.warning("Not every state config is as planned, or product published, in the time allowed; "
                           "reporting what there is")
            break
        time.sleep(60)

    for date, exp in sorted(expected.items()):
        check_state_config(report, date, state_configs.get(date), exp)

    s3 = boto3.client("s3")
    for date, exp in sorted(expected.items()):
        if not exp["fires"]:
            continue
        product = products.get(date)
        if not report.check(product is not None, f"{date}: its product is in GRQ", f"{date}: no L3_DISP_NI for it"):
            continue
        catalog = fetch_catalog(s3, product)
        if report.check(catalog is not None, f"{date}: its job's catalog.json was read",
                        f"{date}: no catalog.json published with its product"):
            check_job_inputs(report, date, catalog, exp)

    report.write()
    sys.exit(1 if report.errors else 0)


if __name__ == "__main__":
    main()

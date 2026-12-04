#!/usr/bin/env python3
"""
Restore and migrate OpenSearch snapshots with schema updates.

Features:
- Restores snapshots with configurable shard settings (from ES templates)
- Supports merge mode for config indices (containers, job_specs, etc.)
- Preserves index aliases during restore
- ISM policy assignments are NOT restored (see the note near the bottom of
  this docstring) -- run tools/sync_state_config_ilm_policy.py afterward

  # TODO: Should this tool restore ISMs?

Usage:
    python3 restore_snapshot_migrate.py https://<Mozart IP>/mozart_es <repository> <snapshot> [options]
"""

import argparse
import fnmatch
import json
import netrc
import re
import requests
import sys
import time
import warnings
from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto, StrEnum
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from urllib3.connectionpool import InsecureRequestWarning

from pcm_commons.util.ssl_utils import CustomCipherAdapter

warnings.filterwarnings("ignore", category=InsecureRequestWarning)

# Path to OpenSearch credentials file
NETRC_OS_PATH = Path("~/.netrc-os").expanduser()

# SDS config holding this cluster's CODE_BUCKET
SDS_CONFIG_PATH = Path("~/.sds/config").expanduser()

# =============================================================================
# Configuration
# =============================================================================

DEFAULT_SHARDS = 8
DEFAULT_REPLICAS = 1

DEFAULT_EXCLUDE_PATTERNS = [
    ".kibana*",
    ".opendistro-ism-config",
    ".opendistro-ism-managed-index-history-*",
    ".opendistro-job-scheduler-lock",
    ".opendistro-reports-*",
    ".opendistro_security*",
    ".opensearch-observability",
    ".opensearch-sap-*",
    "user_rules-grq",
    "user_rules-mozart",
    "top_queries-*",
]

DEFAULT_MERGE_PATTERNS = [
    "containers",
    "hysds_ios-*",
    "job_specs",
]

# HySDS config indices: job_specs reference containers by id, hysds_ios
# reference job_specs by id
CONTAINERS_INDEX = "containers"
JOB_SPECS_INDEX = "job_specs"
HYSDS_IOS_PATTERN = "hysds_ios-*"


# =============================================================================
# Types
# =============================================================================

class RestoreOp(Enum):
    """Type of restore operation to perform."""
    DIRECT = auto()          # Restore directly from snapshot
    DIRECT_UPDATE = auto()   # Restore directly, then update_by_query
    MIGRATE = auto()         # Restore to temp, reindex with new shards
    MERGE = auto()           # Restore to temp, merge into existing
    FIX_ALIASES = auto()     # Restore to temp just to get aliases


class ESEngine(StrEnum):
    ELASTICSEARCH = auto()
    OPENSEARCH = auto()

    def prefix(self):
        return {
            ESEngine.ELASTICSEARCH: 'es',
            ESEngine.OPENSEARCH: 'os',
        }[self]


@dataclass
class Stats:
    """Migration statistics."""
    direct: int = 0
    migrated: int = 0
    merged: int = 0
    aliases_fixed: int = 0
    skipped: int = 0
    errors: int = 0

    def print_summary(self) -> None:
        log_info("=" * 50)
        log_info("Summary")
        log_info("=" * 50)
        for label, value in [
            ("Direct restores", self.direct),
            ("Full migrations", self.migrated),
            ("Merged", self.merged),
            ("Aliases fixed", self.aliases_fixed),
            ("Skipped", self.skipped),
            ("Errors", self.errors),
        ]:
            log_info(f"  {label}: {value}")


# =============================================================================
# Logging
# =============================================================================

def log(level: str, msg: str, file=None) -> None:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {level}: {msg}", file=file or sys.stdout)


def log_info(msg: str) -> None:
    log("INFO", msg)


def log_warn(msg: str) -> None:
    log("WARN", msg)


def log_error(msg: str) -> None:
    log("ERROR", msg, file=sys.stderr)


# =============================================================================
# HTTP Client
# =============================================================================

def get_netrc_credentials(path: Path = NETRC_OS_PATH, entry: str = "default") -> Optional[Tuple[str, str]]:
    """Extract username/password from netrc file.

    Args:
        path: Path to netrc file (default: ~/.netrc-os)
        entry: Machine entry to look up (default: "default")

    Returns:
        Tuple of (username, password) or None if not found
    """
    if not path.exists():
        return None
    try:
        n = netrc.netrc(path)
        credentials = n.authenticators(entry)
        if credentials is not None:
            return credentials[0], credentials[2]
    except (netrc.NetrcParseError, OSError) as e:
        log_warn(f"Failed to parse netrc file {path}: {e}")
    return None


_SESSION = None


def get_session() -> requests.Session:
    """Lazily create and configure the HTTP session."""
    global _SESSION
    if _SESSION is None:
        _SESSION = requests.Session()
        try:
            _SESSION.mount('https://', CustomCipherAdapter())
        except RuntimeError:
            log_warn("CustomCipherAdapter unavailable (no Celery config); "
                     "HTTPS requests will use default SSL settings")
        credentials = get_netrc_credentials()
        if credentials:
            _SESSION.auth = credentials
            log_info(f"Loaded credentials from {NETRC_OS_PATH}")
    return _SESSION


def http_request(
    url: str,
    method: str = "GET",
    data: Optional[Dict] = None,
    timeout: int = 30,
    retries: int = 1,
    retry_delay: int = 5,
) -> Tuple[Optional[Dict], Optional[str]]:
    """Make HTTP request with optional retries."""
    last_error = None
    for attempt in range(retries):
        try:
            response = get_session().request(
                method=method,
                url=url,
                json=data,
                timeout=timeout,
                headers={"Content-Type": "application/json"},
                verify=False,
            )
            response.raise_for_status()
            return (response.json() if response.text else {}), None
        except requests.exceptions.HTTPError as e:
            last_error = f"HTTP {e.response.status_code}: {e.response.text if e.response else str(e)}"
        except requests.exceptions.RequestException as e:
            last_error = f"Request Error: {str(e)}"
        except (json.JSONDecodeError, OSError) as e:
            last_error = str(e)

        if attempt < retries - 1:
            time.sleep(retry_delay)

    return None, last_error


# =============================================================================
# Pattern Matching
# =============================================================================

def matches_any(name: str, patterns: List[str]) -> bool:
    """Check if name matches any of the glob patterns."""
    return any(fnmatch.fnmatch(name, p) for p in patterns)


# =============================================================================
# Code Bucket Checks (NSDS-5295)
# =============================================================================
#
# A config index restored from another cluster carries that cluster's code
# bucket URLs. Workers then pull images from the other cluster's bucket, and
# `sds pkg rm` here deletes the tarball there. A URL is "own" when its bucket is
# this cluster's CODE_BUCKET.

def read_code_bucket(path: Path = SDS_CONFIG_PATH) -> Optional[str]:
    """Return CODE_BUCKET from the SDS config, or None."""
    try:
        for line in path.read_text().splitlines():
            m = re.match(r"^CODE_BUCKET:\s*(\S+)", line)
            if m:
                return m.group(1).strip("'\"") or None
    except OSError:
        pass
    return None


def url_bucket(url) -> Optional[str]:
    """Bucket of an S3 URL, None if it isn't one.

    Handles s3://<endpoint>/<bucket>/<key> (how sdscli and deploy_pges.py write
    image URLs) and s3://<bucket>/<key>; s3s:// (S3 over SSL) is the same.
    """
    if not isinstance(url, str):
        return None
    parsed = urlparse(url)
    if parsed.scheme not in ("s3", "s3s"):
        return None
    if "amazonaws.com" in parsed.netloc:
        return parsed.path.lstrip("/").split("/", 1)[0] or None
    return parsed.netloc or None


def image_urls(url, urls) -> List[str]:
    """URLs of an image: the legacy url plus each value of the multi-arch urls map.

    Raises ValueError if urls is not a JSON object, since the image location
    can't be verified.
    """
    found = [url] if url else []
    if urls:
        try:
            arch_urls = urls if isinstance(urls, dict) else json.loads(urls)
        except (TypeError, json.JSONDecodeError) as e:
            raise ValueError(f"unparsable urls field: {e}") from e
        if not isinstance(arch_urls, dict):
            raise ValueError("urls field is not a JSON object")
        found.extend(arch_urls.values())
    return found


def foreign_urls(urls: List, code_bucket: str) -> List:
    """URLs outside this cluster's code bucket, in first-seen order."""
    foreign = [u for u in urls if url_bucket(u) != code_bucket]
    return list(dict.fromkeys(foreign))


def container_foreign_urls(source: Dict, code_bucket: str) -> List:
    """Image URLs of a containers doc outside the code bucket (ValueError if unparsable)."""
    return foreign_urls(image_urls(source.get("url"), source.get("urls")), code_bucket)


def job_spec_foreign_urls(source: Dict, code_bucket: str) -> List:
    """Dependency image URLs of a job_specs doc outside the code bucket (ValueError if unparsable)."""
    urls = []
    for dep in source.get("dependency_images") or []:
        urls.extend(image_urls(dep.get("container_image_url"), dep.get("container_image_urls")))
    return foreign_urls(urls, code_bucket)


# TODO: Use PIT here?
def scroll_hits(es_url: str, index: str, batch_size: int = 1000) -> Tuple[Optional[List[Dict]], Optional[str]]:
    """Return (every hit in index, None) or (None, error). A missing index is an error."""
    result, error = http_request(
        f"{es_url}/{index}/_search?scroll=5m", method="POST",
        data={"size": batch_size, "query": {"match_all": {}}},
        timeout=120, retries=3, retry_delay=5
    )
    if error:
        return None, error

    hits_all = []
    scroll_id = result.get("_scroll_id")
    hits = result.get("hits", {}).get("hits", [])
    while hits:
        hits_all.extend(hits)
        result, error = http_request(
            f"{es_url}/_search/scroll", method="POST",
            data={"scroll": "5m", "scroll_id": scroll_id}, timeout=120, retries=3, retry_delay=5
        )
        if error:
            break
        scroll_id = result.get("_scroll_id", scroll_id)
        hits = result.get("hits", {}).get("hits", [])

    if scroll_id:
        http_request(f"{es_url}/_search/scroll", method="DELETE", data={"scroll_id": scroll_id})
    return (None, error) if error else (hits_all, None)


# =============================================================================
# Template Loader
# =============================================================================

class TemplateLoader:
    """Loads shard settings from ES template files."""

    def __init__(
            self,
            templates_dirs: Path | List[Path],
            engine: ESEngine
    ):
        self.templates: List[Dict] = []
        self._load(templates_dirs, engine.prefix())

    def _load(self, templates: Path | List[Path], template_prefix: str) -> None:
        if not isinstance(templates, list):
            templates = [templates]

        for template in templates:
            if not template.exists():
                log_warn(f"Templates path not found: {template}")
                return

            if template.is_dir():
                templates_paths = sorted(template.glob(f"{template_prefix}_template*.json"))
            else:
                templates_paths = [template]

            for path in templates_paths:
                render_grq_jinja = path.name in ('os_template.json', 'es_template.json')

                try:
                    if render_grq_jinja:
                        from jinja2 import Template
                        data = json.loads(Template(path.read_text()).render(prefix='grq', alias='grq'))
                    else:
                        data = json.loads(path.read_text())
                    patterns = data.get("index_patterns", [])
                    if isinstance(patterns, str):
                        patterns = [patterns]

                    settings = data.get("template", {}).get("settings", data.get("settings", {}))
                    shards = settings.get("index", {}).get("number_of_shards") or settings.get("number_of_shards")

                    if patterns and shards:
                        self.templates.append({
                            "file": path.name,
                            "patterns": patterns,
                            "shards": int(shards),
                            "priority": data.get("priority", data.get("order", 0)),
                        })
                        log_info(f"Loaded template: {path.name} (patterns: {patterns}, shards: {shards})")
                except (KeyError, TypeError, ValueError) as e:
                    log_warn(f"Failed to load {path}: {e}")

        self.templates.sort(key=lambda t: t["priority"], reverse=True)

    def get_shards(self, index_name: str) -> int:
        """Get target shard count for index based on matching template."""
        for template in self.templates:
            for pattern in template["patterns"]:
                if fnmatch.fnmatch(index_name.lower(), pattern.lower()):
                    return template["shards"]
        return DEFAULT_SHARDS


# =============================================================================
# Snapshot Migrator
# =============================================================================

class SnapshotMigrator:
    """Handles snapshot restoration and migration."""

    # # Painless script to remove duplicate context field
    # CONTEXT_REMOVAL_SCRIPT = """
    #     if (ctx._source.containsKey('context') &&
    #         ctx._source.containsKey('job') &&
    #         ctx._source.job instanceof Map &&
    #         ctx._source.job.containsKey('context')) {
    #         ctx._source.remove('context');
    #     } else {
    #         ctx.op = 'noop';
    #     }
    # """
    #
    # # Painless script to remove accountability from l1_rslc_metadata (gcov_gslc state-configs)
    # GCOV_GSLC_TRANSFORM_SCRIPT = """
    #     if (ctx._source.containsKey('metadata') &&
    #         ctx._source.metadata instanceof Map &&
    #         ctx._source.metadata.containsKey('l1_rslc_metadata') &&
    #         ctx._source.metadata.l1_rslc_metadata instanceof Map &&
    #         ctx._source.metadata.l1_rslc_metadata.containsKey('accountability')) {
    #         ctx._source.metadata.l1_rslc_metadata.remove('accountability');
    #     } else {
    #         ctx.op = 'noop';
    #     }
    # """
    #
    # # Painless script to remove accountability from reference and secondary (network_pair state-configs)
    # NETWORK_PAIR_TRANSFORM_SCRIPT = """
    #     boolean modified = false;
    #     if (ctx._source.containsKey('metadata') && ctx._source.metadata instanceof Map) {
    #         if (ctx._source.metadata.containsKey('reference') &&
    #             ctx._source.metadata.reference instanceof Map &&
    #             ctx._source.metadata.reference.containsKey('accountability')) {
    #             ctx._source.metadata.reference.remove('accountability');
    #             modified = true;
    #         }
    #         if (ctx._source.metadata.containsKey('secondary') &&
    #             ctx._source.metadata.secondary instanceof Map &&
    #             ctx._source.metadata.secondary.containsKey('accountability')) {
    #             ctx._source.metadata.secondary.remove('accountability');
    #             modified = true;
    #         }
    #     }
    #     if (!modified) {
    #         ctx.op = 'noop';
    #     }
    # """
    #
    # # gcov_gslc state-config variants that need accountability removal from l1_rslc_metadata
    # GCOV_GSLC_STATE_CONFIGS = [
    #     "gcov_gslc-state-config",
    #     "gcov_gslc-expired-state-config",
    #     "gcov_gslc-urgent_response_state-config",
    #     "gcov_gslc-urgent_response_expired-state-config",
    # ]
    #
    # # network_pair state-config variants that need accountability removal from reference/secondary
    # NETWORK_PAIR_STATE_CONFIGS = [
    #     "network_pair-state-config",
    #     "network_pair-expired-state-config",
    #     "network_pair-urgent_response_state-config",
    #     "network_pair-urgent_response_expired-state-config",
    # ]

    # Async task polling: seconds between status checks, and how many
    # consecutive failed checks (~5 min) to tolerate before giving up.
    TASK_POLL_INTERVAL = 5
    TASK_POLL_MAX_FAILURES = 60

    def __init__(
        self,
        es_url: str,
        repository: str,
        snapshot: str,
        templates: TemplateLoader,
        dry_run: bool = False,
        replicas: int = DEFAULT_REPLICAS,
        batch_size: int = 1000,
        exclude_patterns: Optional[List[str]] = None,
        merge_patterns: Optional[List[str]] = None,
        overwrite: bool = False,
        fix_aliases: bool = False,
        keep_shards: bool = False,
    ):
        self.es_url = es_url.rstrip("/")
        self.repository = repository
        self.snapshot = snapshot
        self.templates = templates
        self.dry_run = dry_run
        self.replicas = replicas
        self.batch_size = batch_size
        # Use if/else for these fields since passing [] (as returned by parse_patterns) yields the DEFAULT with or
        self.exclude_patterns = exclude_patterns if exclude_patterns is not None else DEFAULT_EXCLUDE_PATTERNS
        self.merge_patterns = merge_patterns if merge_patterns is not None else DEFAULT_MERGE_PATTERNS
        self.overwrite = overwrite
        self.fix_aliases = fix_aliases
        self.keep_shards = keep_shards
        self.stats = Stats()
        self.single_node = self._is_single_node()

    def _is_single_node(self) -> bool:
        """Check if the cluster has only one data node."""
        health, _ = http_request(f"{self.es_url}/_cluster/health", timeout=10)
        if health:
            count = health.get("number_of_data_nodes", 0)
            if count <= 1:
                log_info("Single-node cluster detected; "
                         "accepting yellow health for index readiness")
                return True
        return False

    # -------------------------------------------------------------------------
    # Snapshot API
    # -------------------------------------------------------------------------

    def get_snapshot_indices(self, pattern: Optional[str] = None) -> Tuple[List[str], List[str]]:
        """Get indices from snapshot, filtered by pattern and exclusions."""
        result, error = http_request(f"{self.es_url}/_snapshot/{self.repository}/{self.snapshot}")
        if error or not result.get("snapshots"):
            log_error(f"Failed to get snapshot info: {error}")
            return [], []

        indices = result["snapshots"][0].get("indices", [])

        # Apply include pattern
        if pattern:
            patterns = [p.strip() for p in pattern.split(",")]
            indices = [i for i in indices if matches_any(i, patterns)]

        # Separate included/excluded
        included = [i for i in indices if not matches_any(i, self.exclude_patterns)]
        excluded = [i for i in indices if matches_any(i, self.exclude_patterns)]
        return included, excluded

    def get_snapshot_shard_counts(self) -> Dict[str, int]:
        """Get shard counts for indices in snapshot."""
        log_info("Fetching snapshot shard counts (may take a while for large snapshots)...")
        result, error = http_request(
            f"{self.es_url}/_snapshot/{self.repository}/{self.snapshot}/_status",
            timeout=600, retries=2, retry_delay=10
        )
        if error:
            log_warn(f"Could not get snapshot shard counts: {error}")
            log_warn("All indices will use full migration path")
            return {}

        counts = {}
        for name, info in result.get("snapshots", [{}])[0].get("indices", {}).items():
            total = info.get("shards_stats", {}).get("total", 0)
            if total:
                counts[name] = total
        return counts

    # -------------------------------------------------------------------------
    # Index Operations
    # -------------------------------------------------------------------------

    def index_exists(self, name: str) -> bool:
        result, _ = http_request(f"{self.es_url}/_cat/indices/{name}?format=json")
        return bool(result)

    def delete_index(self, name: str) -> bool:
        if self.dry_run:
            log_info(f"[DRY-RUN] Would delete {name}")
            return True
        _, error = http_request(f"{self.es_url}/{name}", method="DELETE")
        if error:
            log_error(f"Failed to delete {name}: {error}")
            return False
        log_info(f"Deleted {name}")
        return True

    def restore_index(self, source: str, target: str, include_aliases: bool = False) -> bool:
        """Restore index from snapshot."""
        if self.dry_run:
            log_info(f"[DRY-RUN] Would restore {source} -> {target}")
            return True

        data = {"indices": source, "include_global_state": False, "include_aliases": include_aliases}
        if source != target:
            data["rename_pattern"] = "(.+)"
            data["rename_replacement"] = target
        if self.replicas is not None:
            data["index_settings"] = {"index.number_of_replicas": self.replicas}

        # wait_for_completion ensures all documents are restored before returning
        _, error = http_request(
            f"{self.es_url}/_snapshot/{self.repository}/{self.snapshot}/_restore?wait_for_completion=true",
            method="POST", data=data, timeout=1800  # 30 min timeout for large indices
        )
        if error:
            log_error(f"Failed to restore {source}: {error}")
            return False

        log_info(f"Restoring {source}" + (f" -> {target}" if source != target else ""))
        return True

    def wait_for_index(self, name: str, timeout: int = 600, require_green: bool = False) -> bool:
        """Wait for index to be ready."""
        if self.dry_run:
            return True

        required = ("green",) if require_green else ("green", "yellow")
        start = time.time()

        while time.time() - start < timeout:
            result, _ = http_request(f"{self.es_url}/_cat/indices/{name}?h=health,status&format=json")
            if result and result[0].get("status") == "open":
                health = result[0].get("health")
                if health in required:
                    log_info(f"Index {name} ready (health: {health})")
                    return True
                log_info(f"Index {name} health: {health}, waiting...")
            time.sleep(5)

        log_error(f"Timeout waiting for {name}")
        return False

    def create_index(self, name: str, mappings: Dict, shards: int) -> bool:
        """Create index with specified settings."""
        if self.dry_run:
            log_info(f"[DRY-RUN] Would create {name} with {shards} shards")
            return True

        data = {
            "settings": {"number_of_shards": shards, "number_of_replicas": self.replicas},
            "mappings": mappings,
        }
        _, error = http_request(f"{self.es_url}/{name}", method="PUT", data=data, timeout=120, retries=2, retry_delay=10)
        if error:
            log_error(f"Failed to create {name}: {error}")
            return False

        log_info(f"Created {name} with {shards} shards, {self.replicas} replicas")
        return True

    def get_mappings(self, name: str) -> Optional[Dict]:
        result, error = http_request(f"{self.es_url}/{name}/_mapping", timeout=60)
        if error:
            log_error(f"Failed to get mappings for {name}: {error}")
            return None
        return result.get(name, {}).get("mappings", {})

    def get_aliases(self, name: str) -> List[str]:
        """Get aliases for an index."""
        result, _ = http_request(f"{self.es_url}/{name}/_alias", timeout=30)
        if not result:
            return []
        return list(result.get(name, {}).get("aliases", {}).keys())

    def apply_aliases(self, name: str, aliases: List[str]) -> bool:
        """Apply missing aliases to an index."""
        if not aliases:
            return True

        current = self.get_aliases(name)
        missing = [a for a in aliases if a not in current]
        if not missing:
            return True

        if self.dry_run:
            log_info(f"[DRY-RUN] Would apply aliases {missing} to {name}")
            return True

        actions = [{"add": {"index": name, "alias": alias}} for alias in missing]
        _, error = http_request(f"{self.es_url}/_aliases", method="POST", data={"actions": actions}, timeout=60)
        if error:
            log_warn(f"Failed to apply aliases to {name}: {error}")
            return False

        log_info(f"Applied aliases {missing} to {name}")
        return True

    # -------------------------------------------------------------------------
    # Reindex
    # -------------------------------------------------------------------------

    def reindex(self, source: str, target: str, transform: Optional[Callable] = None) -> Tuple[int, int]:
        """Reindex documents with optional transformation."""
        if self.dry_run:
            log_info(f"[DRY-RUN] Would reindex {source} -> {target}")
            return 0, 0

        # Check cluster health before starting
        health, _ = http_request(f"{self.es_url}/_cluster/health", timeout=30)
        if health:
            status = health.get("status", "unknown")
            if status == "red":
                log_error("Cluster health is RED, waiting before reindex...")
                time.sleep(30)

        # Initialize scroll.  TODO: Use PIT?
        result, error = http_request(
            f"{self.es_url}/{source}/_search?scroll=5m", method="POST",
            data={"size": self.batch_size, "query": {"match_all": {}}},
            timeout=120, retries=10, retry_delay=10
        )
        if error:
            log_error(f"Failed to initialize scroll: {error}")
            return 0, 1

        scroll_id = result.get("_scroll_id")
        hits = result.get("hits", {}).get("hits", [])
        total = result.get("hits", {}).get("total", {})
        total_docs = total.get("value", 0) if isinstance(total, dict) else total

        if total_docs:
            log_info(f"Reindexing {total_docs} documents...")

        success_count, error_count = 0, 0

        while hits:
            bulk_lines = []
            for doc in hits:
                if transform:
                    doc = transform(doc)
                bulk_lines.append(json.dumps({"index": {"_index": target, "_id": doc["_id"]}}))
                bulk_lines.append(json.dumps(doc.get("_source", {})))

            if bulk_lines:
                bulk_body = "\n".join(bulk_lines) + "\n"

                # Retry logic for bulk requests
                max_retries = 3
                for attempt in range(max_retries):
                    try:
                        response = get_session().post(
                            f"{self.es_url}/_bulk",
                            data=bulk_body.encode(),
                            headers={"Content-Type": "application/x-ndjson"},
                            timeout=120,
                            verify=False,
                        )
                        response.raise_for_status()
                        bulk_result = response.json()
                        errors_logged = 0
                        for item in bulk_result.get("items", []):
                            index_result = item.get("index", {})
                            if index_result.get("error"):
                                error_count += 1
                                # Log first 3 errors for debugging
                                if errors_logged < 3:
                                    doc_id = index_result.get("_id", "unknown")
                                    err_type = index_result["error"].get("type", "unknown")
                                    err_reason = index_result["error"].get("reason", "unknown")
                                    log_error(f"Doc {doc_id}: {err_type} - {err_reason[:200]}")
                                    errors_logged += 1
                            else:
                                success_count += 1
                        break  # Success, exit retry loop
                    except (requests.exceptions.RequestException, json.JSONDecodeError, TimeoutError) as e:
                        if attempt < max_retries - 1:
                            log_warn(f"Bulk request failed (attempt {attempt + 1}/{max_retries}): {e}")
                            time.sleep(5 * (attempt + 1))  # Exponential backoff
                        else:
                            log_error(f"Bulk request failed after {max_retries} attempts: {e}")
                            error_count += len(hits)

                # Small pause between batches to reduce cluster pressure
                time.sleep(0.5)

            result, _ = http_request(
                f"{self.es_url}/_search/scroll", method="POST",
                data={"scroll": "5m", "scroll_id": scroll_id}, timeout=120
            )
            hits = result.get("hits", {}).get("hits", []) if result else []

        if scroll_id:
            http_request(f"{self.es_url}/_search/scroll", method="DELETE", data={"scroll_id": scroll_id})

        log_info(f"Reindexed {success_count} documents" + (f", {error_count} errors" if error_count else ""))
        return success_count, error_count

    def native_reindex(self, source: str, target: str) -> Tuple[int, int]:
        """Use OpenSearch native _reindex API for large indices without transforms.

        This is more efficient than scroll+bulk for indices that don't need
        document transformation (e.g., L0A_L_RRST mapping migration).
        """
        if self.dry_run:
            log_info(f"[DRY-RUN] Would native reindex {source} -> {target}")
            return 0, 0

        # Get document count first
        count_result, _ = http_request(f"{self.es_url}/{source}/_count", timeout=30)
        total_docs = count_result.get("count", 0) if count_result else 0
        log_info(f"Native reindex {total_docs} documents (async)...")

        # Start async reindex
        reindex_body = {
            "source": {"index": source},
            "dest": {"index": target}
        }
        result, error = http_request(
            f"{self.es_url}/_reindex?wait_for_completion=false&refresh=true",
            method="POST", data=reindex_body, timeout=60
        )

        if error or not result:
            log_error(f"Failed to start native reindex: {error}")
            return 0, total_docs

        task_id = result.get("task")
        if not task_id:
            log_error("No task ID returned from _reindex")
            return 0, total_docs

        log_info(f"Reindex task started: {task_id}")
        return self._wait_for_reindex_task(task_id, total_docs)

    def _wait_for_reindex_task(self, task_id: str, total_docs: int) -> Tuple[int, int]:
        """Poll an async reindex task until it completes or is known lost.

        A 404 means the task ended without storing its result (e.g. the
        cluster went read-only on a full disk), so it will never complete.
        """
        failed_checks = 0
        while True:
            time.sleep(self.TASK_POLL_INTERVAL)
            task_result, error = http_request(f"{self.es_url}/_tasks/{task_id}", timeout=30)

            if not task_result:
                if error and error.startswith("HTTP 404"):
                    log_error(f"Reindex task {task_id} is gone without a stored result")
                    return 0, total_docs
                failed_checks += 1
                if failed_checks >= self.TASK_POLL_MAX_FAILURES:
                    log_error(f"Giving up on reindex task {task_id} after "
                              f"{failed_checks} failed status checks: {error}")
                    return 0, total_docs
                log_warn(f"Failed to get task status ({failed_checks}/"
                         f"{self.TASK_POLL_MAX_FAILURES}), retrying...")
                continue
            failed_checks = 0

            if task_result.get("completed"):
                return self._reindex_task_counts(task_result)

            # Log progress
            task_status = task_result.get("task", {}).get("status", {})
            created = task_status.get("created", 0)
            total = task_status.get("total", total_docs)
            if total > 0:
                pct = created * 100 // total
                log_info(f"Reindex progress: {created}/{total} ({pct}%)")

    @staticmethod
    def _reindex_task_counts(task_result: Dict) -> Tuple[int, int]:
        """Return (success, error) counts from a completed reindex task."""
        response = task_result.get("response", {})
        failures = response.get("failures", [])
        success_count = response.get("created", 0) + response.get("updated", 0)
        error_count = len(failures)

        if failures:
            log_error(f"Reindex had {error_count} failures")
            for f in failures[:3]:
                log_error(f"  {f.get('cause', {}).get('reason', 'unknown')[:200]}")

        log_info(f"Native reindex complete: {success_count} documents" +
                 (f", {error_count} errors" if error_count else ""))
        return success_count, error_count

    # -------------------------------------------------------------------------
    # Data Transforms
    # -------------------------------------------------------------------------

    # @staticmethod
    # def needs_context_removal(name: str) -> bool:
    #     """Check if index needs duplicate context field removal."""
    #     return name.startswith("job_status") or name == "job_failed"
    #
    # def needs_gcov_gslc_transform(self, name: str) -> bool:
    #     """Check if index is a gcov_gslc state-config needing accountability removal."""
    #     return any(sc in name for sc in self.GCOV_GSLC_STATE_CONFIGS)
    #
    # def needs_network_pair_transform(self, name: str) -> bool:
    #     """Check if index is a network_pair state-config needing accountability removal."""
    #     return any(sc in name for sc in self.NETWORK_PAIR_STATE_CONFIGS)
    #
    # @staticmethod
    # def needs_mapping_migration(name: str) -> bool:
    #     """Check if index needs reindex to apply new mapping.
    #
    #     L0A_L_RRST indices need reindex because the template now has
    #     'enabled: false' for the inputs field, which only takes effect
    #     when the index is created with the new mapping.
    #
    #     State-config indices (grq_*state-config) need reindex because
    #     the template now has 'enabled: false' for daac_download_urls,
    #     l0b_beam_name_dict, and l1_rslc_metadata fields to prevent ES
    #     mapping explosion. The bare "state-config" match (no leading
    #     hyphen) also covers the urgent_response variants whose index
    #     names end in "_state-config" (NSDS-5540/NSDS-5545).
    #     """
    #     name_lower = name.lower()
    #     return "_l0a_l_rrst" in name_lower or "state-config" in name_lower
    #
    # @staticmethod
    # def transform_remove_context(doc: Dict) -> Dict:
    #     """Remove duplicate context field during reindex."""
    #     source = doc.get("_source", {})
    #     if "context" in source and "job" in source and "context" in source.get("job", {}):
    #         del source["context"]
    #     return doc
    #
    # @staticmethod
    # def transform_gcov_gslc(doc: Dict) -> Dict:
    #     """Remove accountability from l1_rslc_metadata during reindex."""
    #     source = doc.get("_source", {})
    #     metadata = source.get("metadata", {})
    #     if isinstance(metadata, dict):
    #         l1_rslc_met = metadata.get("l1_rslc_metadata", {})
    #         if isinstance(l1_rslc_met, dict) and "accountability" in l1_rslc_met:
    #             del l1_rslc_met["accountability"]
    #     return doc
    #
    # @staticmethod
    # def transform_network_pair(doc: Dict) -> Dict:
    #     """Remove accountability from reference and secondary during reindex."""
    #     source = doc.get("_source", {})
    #     metadata = source.get("metadata", {})
    #     if isinstance(metadata, dict):
    #         for field in ("reference", "secondary"):
    #             obj = metadata.get(field, {})
    #             if isinstance(obj, dict) and "accountability" in obj:
    #                 del obj["accountability"]
    #     return doc
    #
    # def update_by_query_remove_context(self, name: str) -> bool:
    #     """Remove duplicate context field via Painless script."""
    #     if self.dry_run:
    #         log_info(f"[DRY-RUN] Would remove context via update_by_query on {name}")
    #         return True
    #
    #     log_info("Removing duplicate context via update_by_query...")
    #     data = {
    #         "script": {"source": self.CONTEXT_REMOVAL_SCRIPT, "lang": "painless"},
    #         "query": {"match_all": {}}
    #     }
    #
    #     result, error = http_request(
    #         f"{self.es_url}/{name}/_update_by_query?conflicts=proceed&wait_for_completion=true&slices=auto&scroll_size=100&refresh=false",
    #         method="POST", data=data, timeout=600
    #     )
    #     if error:
    #         log_error(f"Failed to remove context from {name}: {error}")
    #         return False
    #
    #     log_info(f"Updated {result.get('updated', 0)} documents, {result.get('noops', 0)} skipped")
    #     return True
    #
    # def update_by_query_gcov_gslc(self, name: str) -> bool:
    #     """Remove accountability from l1_rslc_metadata via Painless script."""
    #     if self.dry_run:
    #         log_info(f"[DRY-RUN] Would remove l1_rslc_metadata.accountability via update_by_query on {name}")
    #         return True
    #
    #     log_info("Removing l1_rslc_metadata.accountability via update_by_query...")
    #     data = {
    #         "script": {"source": self.GCOV_GSLC_TRANSFORM_SCRIPT, "lang": "painless"},
    #         "query": {"match_all": {}}
    #     }
    #
    #     result, error = http_request(
    #         f"{self.es_url}/{name}/_update_by_query?conflicts=proceed&wait_for_completion=true&slices=auto&scroll_size=100&refresh=false",
    #         method="POST", data=data, timeout=600
    #     )
    #     if error:
    #         log_error(f"Failed to transform gcov_gslc state-config {name}: {error}")
    #         return False
    #
    #     log_info(f"Updated {result.get('updated', 0)} documents, {result.get('noops', 0)} skipped")
    #     return True
    #
    # def update_by_query_network_pair(self, name: str) -> bool:
    #     """Remove accountability from reference/secondary via Painless script."""
    #     if self.dry_run:
    #         log_info(f"[DRY-RUN] Would remove reference/secondary accountability via update_by_query on {name}")
    #         return True
    #
    #     log_info("Removing reference/secondary accountability via update_by_query...")
    #     data = {
    #         "script": {"source": self.NETWORK_PAIR_TRANSFORM_SCRIPT, "lang": "painless"},
    #         "query": {"match_all": {}}
    #     }
    #
    #     result, error = http_request(
    #         f"{self.es_url}/{name}/_update_by_query?conflicts=proceed&wait_for_completion=true&slices=auto&scroll_size=100&refresh=false",
    #         method="POST", data=data, timeout=600
    #     )
    #     if error:
    #         log_error(f"Failed to transform network_pair state-config {name}: {error}")
    #         return False
    #
    #     log_info(f"Updated {result.get('updated', 0)} documents, {result.get('noops', 0)} skipped")
    #     return True

    # -------------------------------------------------------------------------
    # Index Processing
    # -------------------------------------------------------------------------

    def determine_operation(self, name: str, snapshot_shards: int, exists: bool) -> Tuple[Optional[RestoreOp], str]:
        """Determine the appropriate restore operation for an index."""
        target_shards = self.templates.get_shards(name)
        # needs_context = self.needs_context_removal(name)
        # needs_gcov_gslc = self.needs_gcov_gslc_transform(name)
        # needs_network_pair = self.needs_network_pair_transform(name)
        # needs_mapping = self.needs_mapping_migration(name)
        # needs_transform = needs_context or needs_gcov_gslc or needs_network_pair

        if exists:
            if self.overwrite:
                pass  # Continue to shard check below after deletion
            elif matches_any(name, self.merge_patterns):
                return RestoreOp.MERGE, "merging into existing index"
            elif self.fix_aliases:
                return RestoreOp.FIX_ALIASES, "fixing aliases on existing index"
            else:
                return None, "exists (use --overwrite, --merge, or --fix-aliases)"

        # Check if shards match (ignored when keep_shards is True)
        shards_match = self.keep_shards or (snapshot_shards == target_shards)

        # Build transform/migration description
        transform_desc = []
        # if needs_context:
        #     transform_desc.append("context removal")
        # if needs_gcov_gslc:
        #     transform_desc.append("gcov_gslc accountability removal")
        # if needs_network_pair:
        #     transform_desc.append("network_pair accountability removal")
        # if needs_mapping:
        #     transform_desc.append("mapping migration (inputs disabled)")
        #
        # # Force MIGRATE if mapping migration needed (must reindex to apply new mapping)
        # if needs_mapping:
        #     reason = "mapping migration required"
        #     if not shards_match:
        #         reason = f"shard mismatch ({snapshot_shards} -> {target_shards}) + {reason}"
        #     return RestoreOp.MIGRATE, reason
        # elif not shards_match:
        if not shards_match:
            reason = f"shard mismatch ({snapshot_shards} -> {target_shards})"
            if transform_desc:
                reason += f" + {', '.join(transform_desc)}"
            return RestoreOp.MIGRATE, reason
        # elif needs_transform:
        #     return RestoreOp.DIRECT_UPDATE, f"{', '.join(transform_desc)} via update_by_query"
        else:
            return RestoreOp.DIRECT, f"shards match ({snapshot_shards})"

    def process_index(self, name: str, snapshot_shards: int) -> bool:
        """Process a single index."""
        log_info("=" * 50)
        log_info(f"Processing: {name}")

        exists = self.index_exists(name)
        op, reason = self.determine_operation(name, snapshot_shards, exists)

        # Handle skip case
        if op is None:
            log_warn(f"Skipping: {reason}")
            self.stats.skipped += 1
            return True

        # Handle overwrite
        if exists and self.overwrite:
            log_info("Index exists, overwriting...")
            if not self.delete_index(name):
                return False

        log_info(f"Operation: {op.name.lower().replace('_', ' ')} ({reason})")

        # Dispatch to appropriate handler
        handlers = {
            RestoreOp.DIRECT: self._do_direct,
            RestoreOp.DIRECT_UPDATE: self._do_direct_update,
            RestoreOp.MIGRATE: self._do_migrate,
            RestoreOp.MERGE: self._do_merge,
            RestoreOp.FIX_ALIASES: self._do_fix_aliases,
        }
        return handlers[op](name)

    def _do_direct(self, name: str) -> bool:
        """Direct restore from snapshot."""
        if not self.restore_index(name, name, include_aliases=True):
            return False
        if not self.wait_for_index(name):
            return False
        self.stats.direct += 1
        return True

    def _do_direct_update(self, name: str) -> bool:
        """Direct restore, then update_by_query for data transforms."""
        if not self.restore_index(name, name, include_aliases=True):
            return False
        # Wait for green health with extended timeout (60 min) for large indices;
        # on single-node clusters, accept yellow (replicas can't be assigned)
        if not self.wait_for_index(name, timeout=3600,
                                   require_green=not self.single_node):
            return False

        # Apply applicable transforms via update_by_query
        # if self.needs_context_removal(name):
        #     if not self.update_by_query_remove_context(name):
        #         return False
        # if self.needs_gcov_gslc_transform(name):
        #     if not self.update_by_query_gcov_gslc(name):
        #         return False
        # if self.needs_network_pair_transform(name):
        #     if not self.update_by_query_network_pair(name):
        #         return False

        self.stats.direct += 1
        return True

    def _do_via_temp(
        self,
        name: str,
        create_target: bool = False,
        reindex: bool = False,
        # transform: Optional[Callable] = None,
        # use_template_mapping: bool = False,
    ) -> bool:
        """
        Unified temp-based restore flow:
        1. Restore to temp index (with aliases)
        2. Wait for temp to be ready
        3. Optionally create target index with new settings
        4. Optionally reindex from temp to target
        5. Apply aliases from temp to final index
        6. Delete temp

        Args:
            use_template_mapping: If True, create index without explicit mappings
                                  to let OpenSearch apply index templates.
        """
        temp_name = f"restore_temp_{name}"

        # Step 0: Clean up any leftover temp index from previous failed runs
        if not self.dry_run and self.index_exists(temp_name):
            log_warn(f"Cleaning up leftover temp index: {temp_name}")
            self.delete_index(temp_name)

        # Step 1: Restore to temp with aliases
        if not self.restore_index(name, temp_name, include_aliases=True):
            return False

        # Step 2: Wait for temp index to be ready
        # Yellow is sufficient for temp indices - we only read from them
        # (primary shards available, replicas may be unassigned)
        if not self.wait_for_index(temp_name, require_green=False):
            self.delete_index(temp_name)
            return False

        # Get aliases from temp (skip during dry run since temp doesn't exist)
        aliases = [] if self.dry_run else self.get_aliases(temp_name)

        # Step 3: Create target with new settings if needed
        if create_target:
            shards = self.templates.get_shards(name)
            if False: #  use_template_mapping:
                pass
                # Let OpenSearch apply index templates for new mapping
                # log_info("Using template mapping for new index")
                # if not self.create_index(name, {}, shards):
                #     self.delete_index(temp_name)
                #     return False
            else:
                # Use mappings from source index (skip fetch during dry run
                # since the temp index doesn't actually exist)
                if self.dry_run:
                    mappings = {}
                else:
                    mappings = self.get_mappings(temp_name)
                    if mappings is None:
                        self.delete_index(temp_name)
                        return False
                if not self.create_index(name, mappings, shards):
                    self.delete_index(temp_name)
                    return False

        # Step 4: Reindex if needed
        if reindex:
            if False:  # transform:
                pass
                # # Use scroll+bulk for indices needing document transformation
                # log_info("Applying transform during reindex (scroll+bulk)")
                # success_count, error_count = self.reindex(temp_name, name, transform)
            else:
                # Use native _reindex API for mapping-only migrations (more efficient)
                log_info("Using native _reindex API (no transform needed)")
                success_count, error_count = self.native_reindex(temp_name, name)

            # Check for excessive errors (> 10% failure rate)
            total = success_count + error_count
            if total > 0 and error_count > 0:
                error_rate = error_count / total
                if error_rate > 0.1:  # More than 10% errors
                    log_error(f"Reindex failed: {error_count}/{total} documents ({error_rate:.1%}) had errors")
                    log_error(f"Keeping temp index {temp_name} for recovery")
                    log_error(f"Deleting incomplete target index {name}")
                    self.delete_index(name)
                    return False

        # Step 5: Apply aliases to final index
        self.apply_aliases(name, aliases)

        # Step 6: Cleanup
        self.delete_index(temp_name)
        return True

    def _do_migrate(self, name: str) -> bool:
        """Full migration: restore to temp, create new index, reindex."""
        # Build combined transform function for applicable transforms
        # transforms = []
        # if self.needs_context_removal(name):
        #     transforms.append(self.transform_remove_context)
        # if self.needs_gcov_gslc_transform(name):
        #     transforms.append(self.transform_gcov_gslc)
        # if self.needs_network_pair_transform(name):
        #     transforms.append(self.transform_network_pair)
        #
        # def combined_transform(doc: Dict) -> Dict:
        #     for t in transforms:
        #         doc = t(doc)
        #     return doc

        # transform = combined_transform if transforms else None
        # transform = None

        # Use template mapping for indices that need new mapping applied
        # use_template_mapping = self.needs_mapping_migration(name)
        # use_template_mapping = False

        success = self._do_via_temp(
            name,
            create_target=True,
            reindex=True,
            # transform=transform,
            # use_template_mapping=use_template_mapping,
        )
        if success:
            self.stats.migrated += 1
        return success

    def _do_merge(self, name: str) -> bool:
        """Merge snapshot data into existing index."""
        success = self._do_via_temp(name, create_target=False, reindex=True)
        if success:
            self.stats.merged += 1
        return success

    def _do_fix_aliases(self, name: str) -> bool:
        """Fix aliases on existing index by restoring temp to get aliases."""
        success = self._do_via_temp(name, create_target=False, reindex=False)
        if success:
            self.stats.aliases_fixed += 1
        return success

    # -------------------------------------------------------------------------
    # Main Entry Point
    # -------------------------------------------------------------------------

    def run(self, index_pattern: Optional[str] = None) -> bool:
        """Run the migration process."""
        # Print configuration
        log_info("Snapshot Migration")
        log_info(f"  Repository: {self.repository}")
        log_info(f"  Snapshot: {self.snapshot}")
        log_info(f"  Dry run: {self.dry_run}")
        log_info(f"  Overwrite: {self.overwrite}")
        log_info(f"  Fix aliases: {self.fix_aliases}")
        log_info(f"  Keep shards: {self.keep_shards}")
        log_info(f"  Replicas: {self.replicas}")
        log_info(f"  Templates: {len(self.templates.templates)} loaded")
        log_info(f"  Exclude patterns: {self.exclude_patterns}")
        log_info(f"  Merge patterns: {self.merge_patterns}")
        print()

        # Get indices from snapshot
        indices, excluded = self.get_snapshot_indices(index_pattern)
        if not indices:
            log_error("No indices found matching pattern")
            return False

        if excluded:
            log_info(f"Excluding {len(excluded)} indices")

        # Show which merge patterns actually apply to the selected indices
        if self.merge_patterns:
            applicable = [i for i in indices if matches_any(i, self.merge_patterns)]
            if applicable:
                log_info(f"Indices matching merge patterns (will merge into existing): {applicable}")
            else:
                log_info("No selected indices match merge patterns (merge patterns will not apply)")

        log_info(f"Processing {len(indices)} indices")
        print()

        # Get shard counts for optimization
        shard_counts = self.get_snapshot_shard_counts()

        # Process each index
        for name in sorted(indices):
            try:
                if not self.process_index(name, shard_counts.get(name, 0)):
                    if not matches_any(name, self.merge_patterns):
                        self.stats.errors += 1
            except KeyboardInterrupt:
                log_warn("Interrupted by user")
                break
            except (OSError, ValueError) as e:
                log_error(f"Error processing {name}: {e}")
                self.stats.errors += 1
            print()

        self.stats.print_summary()
        return self.stats.errors == 0


# =============================================================================
# Container Audit (NSDS-5295)
# =============================================================================

def audit_containers(es_url: str, code_bucket: str, batch_size: int = 1000) -> int:
    """Report config docs on a live cluster that reference another code bucket or
    point at a container/job_spec that isn't there. Read-only.

    Returns 0 if clean, 1 if any were found, 2 if an index couldn't be read. A
    missing containers or job_specs index is an error too: it means the wrong
    cluster or URL, and must not look like a clean cluster.
    """
    es_url = es_url.rstrip("/")
    log_info(f"Auditing config indices on {es_url} against code bucket {code_bucket}")

    docs = {}
    for index in (CONTAINERS_INDEX, JOB_SPECS_INDEX, HYSDS_IOS_PATTERN):
        hits, error = scroll_hits(es_url, index, batch_size)
        if error:
            log_error(f"Failed to read {index}: {error}")
            return 2
        docs[index] = hits
    container_ids = {hit["_id"] for hit in docs[CONTAINERS_INDEX]}
    job_spec_ids = {hit["_id"] for hit in docs[JOB_SPECS_INDEX]}

    findings = []
    for hit in docs[CONTAINERS_INDEX]:
        try:
            foreign = container_foreign_urls(hit.get("_source", {}), code_bucket)
        except ValueError as e:
            foreign = [str(e)]
        if foreign:
            findings.append(f"container {hit['_id']}: image outside code bucket: {', '.join(map(str, foreign))}")

    for hit in docs[JOB_SPECS_INDEX]:
        source = hit.get("_source", {})
        if source.get("container") not in container_ids:
            findings.append(f"job_spec {hit['_id']}: container {source.get('container')} not on this cluster")
            continue
        try:
            foreign = job_spec_foreign_urls(source, code_bucket)
        except ValueError as e:
            foreign = [str(e)]
        if foreign:
            findings.append(f"job_spec {hit['_id']}: dependency image outside code bucket: "
                            f"{', '.join(map(str, foreign))}")

    for hit in docs[HYSDS_IOS_PATTERN]:
        job_spec = hit.get("_source", {}).get("job-specification")
        if job_spec not in job_spec_ids:
            findings.append(f"hysds_io {hit['_id']} ({hit.get('_index')}): job_spec {job_spec} not on this cluster")

    for finding in findings:
        log_warn(finding)
    log_info(f"Checked {len(docs[CONTAINERS_INDEX])} containers, {len(docs[JOB_SPECS_INDEX])} job_specs, "
             f"{len(docs[HYSDS_IOS_PATTERN])} hysds_ios: {len(findings)} finding(s)")
    return 1 if findings else 0


# =============================================================================
# CLI
# =============================================================================

def find_repo_root() -> Optional[Path]:
    """Find nisar-pcm repo root by looking for conf/sds/files."""
    script_dir = Path(__file__).resolve().parent
    for parent in [script_dir] + list(script_dir.parents):
        if (parent / "conf" / "sds" / "files").exists():
            return parent
    return None


def parse_patterns(arg_value: Optional[str], default: List[str], disabled: bool) -> List[str]:
    """Parse comma-separated pattern argument."""
    if disabled:
        return []
    if arg_value:
        return [p.strip() for p in arg_value.split(",")]
    return default


def main():
    parser = argparse.ArgumentParser(
        description="Restore and migrate OpenSearch snapshots with schema updates",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Dry run
  %(prog)s https://<Mozart IP>/mozart_es my_repo snapshot_2025 --dry-run

  # Restore specific indices
  %(prog)s https://<Mozart IP>/mozart_es my_repo snapshot_2025 -i "job_status-2025.01.*"

  # Force overwrite existing indices
  %(prog)s https://<Mozart IP>/mozart_es my_repo snapshot_2025 --overwrite

  # Fix aliases on already-restored indices
  %(prog)s https://<Mozart IP>/mozart_es my_repo snapshot_2025 --fix-aliases

  # Audit this cluster's config indices for other clusters' code buckets (read-only)
  %(prog)s https://<Mozart IP>/mozart_es --audit-containers

Notes:
  - Shard settings loaded from conf/sds/files/
  - Restoring config indices from another cluster brings that cluster's
    container docs, which point at its code bucket. Run --audit-containers
    after any restore (including the blue/green cutover's native restore) and
    before any `sds pkg rm` (NSDS-5295). It lists containers outside this
    cluster's CODE_BUCKET (from ~/.sds/config, or --code-bucket), job_specs
    with images outside it or a missing container, and hysds_ios with a
    missing job_spec. For a listed container this cluster also deploys,
    re-import its package (`sds pkg import ~/mozart/pkgs/<pkg>.sdspkg.tar`)
    to point it back at this cluster's code bucket; use `sds pkg rm <id>
    --keep-tarball` only for containers this cluster never deployed. For a
    job_spec whose dependency image is outside the code bucket, re-import its
    container's package. Missing container/job_spec findings are informational.
    Exit 0 = clean, 1 = findings, 2 = an index couldn't be read or is missing.
  - System indices excluded by default (.kibana*, .opendistro-*, user_rules-*)
  - ISM policy assignments do NOT come over with the restore: this tool
    excludes .opendistro-ism-config from DEFAULT_EXCLUDE_PATTERNS, and
    OpenSearch's ism_template priority-based auto-attach only binds a policy
    at index *creation* time, not on restore. Run
    tools/sync_state_config_ilm_policy.py (or `fab -f ~/.sds/cluster.py -R grq
    sweep_state_config_ism_policy`) against the target venue after every
    restore/cutover so state-config indices actually carry their intended
    ISM policy forward.
"""
    )

    parser.add_argument("es_url", help="OpenSearch URL")
    parser.add_argument("repository", nargs="?", help="Snapshot repository name (not used with --audit-containers)")
    parser.add_argument("snapshot", nargs="?", help="Snapshot name (not used with --audit-containers)")

    parser.add_argument("-i", "--indices", help="Index pattern to restore (comma-separated)")
    parser.add_argument("-n", "--dry-run", action="store_true", help="Show what would be done")
    parser.add_argument("--overwrite", action="store_true", help="Delete existing indices before restore")
    parser.add_argument("--fix-aliases", action="store_true", help="Fix missing aliases on existing indices")
    parser.add_argument("--templates-dirs", help="Paths to templates directories", dest="templates_dir",
                        nargs="+")
    parser.add_argument("--replicas", type=int, default=DEFAULT_REPLICAS, help="Number of replicas")
    parser.add_argument("--batch-size", type=int, default=1000, help="Reindex batch size")
    parser.add_argument("--exclude", help="Exclude patterns (comma-separated)")
    parser.add_argument("--no-exclude", action="store_true", help="Disable default exclusions")
    parser.add_argument("--merge", help="Merge patterns (comma-separated)")
    parser.add_argument("--no-merge", action="store_true", help="Disable default merge patterns")
    parser.add_argument("--keep-shards", action="store_true",
                        help="Keep original shard count from snapshot (skip shard mismatch migration)")
    parser.add_argument("--audit-containers", action="store_true",
                        help="Only report config docs on this cluster that reference another "
                             "code bucket or a missing container/job_spec (read-only)")
    parser.add_argument("--code-bucket",
                        help="With --audit-containers: this cluster's code bucket name, e.g. "
                             f"nisar-ops-cc-pop1 (default: from {SDS_CONFIG_PATH})")
    parser.add_argument('--es-engine', type=ESEngine, choices=list(ESEngine), default=ESEngine.OPENSEARCH,
                        help="Elasticsearch engine to use (default: %(default)s)")

    args = parser.parse_args()

    if args.audit_containers:
        code_bucket = args.code_bucket or read_code_bucket()
        if not code_bucket:
            log_error(f"No code bucket: pass --code-bucket or run where {SDS_CONFIG_PATH} has CODE_BUCKET")
            sys.exit(2)
        sys.exit(audit_containers(args.es_url, code_bucket, args.batch_size))

    if not args.repository or not args.snapshot:
        parser.error("repository and snapshot are required unless --audit-containers is given")

    # Find templates directory
    if args.templates_dir:
        templates_dirs = [Path(d) for d in args.templates_dir]
    else:
        repo_root = find_repo_root()
        if not repo_root:
            log_error("Could not find repo root. Use --templates-dir.")
            sys.exit(1)
        log_info(f"Found repo root: {repo_root}")

        conf_files = repo_root / "conf" / "sds" / "files"
        templates_dirs = [
            conf_files,
            conf_files / "event_status.template",
            conf_files / "job_status.template",
            conf_files / "task_status.template",
            conf_files / "worker_status.template",
        ]

        if args.es_engine == ESEngine.OPENSEARCH:
            templates_dirs.extend(
                [
                    conf_files / "opensearch",
                    conf_files / "opensearch" / "grq_os_templates",
                ]
            )
        else:
            templates_dirs.extend(
                [
                    conf_files / "elasticsearch",
                    conf_files / "elasticsearch" / "grq_es_templates"
                ]
            )

        log_info(f'Using templates dirs: {templates_dirs}')

    exclude = parse_patterns(args.exclude, DEFAULT_EXCLUDE_PATTERNS, args.no_exclude)
    merge = parse_patterns(args.merge, DEFAULT_MERGE_PATTERNS, args.no_merge)

    # Run migration
    migrator = SnapshotMigrator(
        es_url=args.es_url,
        repository=args.repository,
        snapshot=args.snapshot,
        templates=TemplateLoader(templates_dirs, args.es_engine),
        dry_run=args.dry_run,
        replicas=args.replicas,
        batch_size=args.batch_size,
        exclude_patterns=exclude,
        merge_patterns=merge,
        overwrite=args.overwrite,
        fix_aliases=args.fix_aliases,
        keep_shards=args.keep_shards,
    )

    success = migrator.run(args.indices)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

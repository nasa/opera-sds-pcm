# Smoke Test E2E

End-to-end smoke test that provisions a PCM cluster, triggers processing for a
known set of inputs, and verifies that expected output products appear in GRQ.

Currently exercises **DSWx-HLS**. Designed to add more PGEs incrementally.

## How It Works

1. Jenkins provisions a fresh PCM cluster via Terraform (`main.tf` → `modules/common`)
2. `run_smoke_test.sh` runs on Mozart:
   - Disables PGE simulation mode
   - Invokes the L30 and S30 subscriber Lambdas with a known timestamp
   - Polls GRQ Elasticsearch until expected products appear (or timeout)
   - Verifies CNM-S was sent, mocks CNM-R, verifies delivery status
3. `check_pcm.py` asserts SUCCESS in the result files → JUnit XML
4. The cluster is destroyed afterwards, unless the run failed and `KEEP_ON_FAILURE=true`
   (manual debugging). If a stage fails or times out before Auto-Destroy, a fallback destroy
   runs in the post block.

## Setup

Copy `smoke_test_e2e_infra.env.template` to `/data/home/hysdsops/smoke_test_e2e_infra.env`
on the Jenkins CI machine and fill in all values. This file is **not** committed to
version control.

## PR Gating

PRs against `develop` are smoke-tested automatically, one at a time, and the result is
reported as the `jenkins/smoke-test-e2e` commit status. Jenkins polls GitHub; nothing on
GitHub calls into Jenkins.

| File | Jenkins job | Role |
|---|---|---|
| `Jenkinsfile` | `smoke-tests/dev-e2e-smoke` | The smoke test. With `COMMIT_SHA` set it deploys that exact commit and posts statuses. |
| `Jenkinsfile.pr-poller` | `smoke-tests/smoke-test-pr-poller` | Every 10 min: picks the next untested PR head SHA and runs the smoke test on it, waiting for it to finish. |
| `Jenkinsfile.queue-refresh` | `smoke-tests/smoke-test-queue` | Every 5 min: posts `Queued - N ahead` statuses and publishes the **Smoke Test Queue** page. |
| `pr_queue.groovy` | (loaded by all three) | GitHub API helpers and the queue order, so the queue page matches what the poller dispatches. |

- **Eligible PRs:** target `develop`, branch in `nasa/opera-sds-pcm` (forks are never
  built), author is an owner/member/collaborator, not a draft. Only the PR's *current* head
  SHA is tested; commits superseded while waiting are skipped.
- **Order:** PRs labeled `smoke-test-retry` first, then the nightly `develop` run (01:00–06:00
  America/Los_Angeles, only if `develop`'s head has no result yet), then first-queued first.
  A push gives the PR a new head SHA, which joins the back of the queue.
- **Re-running:** add the `smoke-test-retry` label (removed automatically when the run is
  dispatched), or run `dev-e2e-smoke` by hand with `COMMIT_SHA` set.
- **Cancelling:**
  - *Queued:* add the `smoke-test-hold` label. The PR shows `Not queued: smoke-test-hold label`
    until the label is removed, then re-queues at the back. Hold beats retry.
  - *Running:* abort the `dev-e2e-smoke` build. It posts `error: Smoke test aborted` and isn't
    re-dispatched. (Add the hold label first if the build is still waiting for the PR slot:
    those aborts post nothing, so the PR would be dispatched again.)
- **Status lifecycle:** `Queued - N ahead` → `Running` (links to the build) → success /
  failure (assertions or pipeline) / error (aborted or timed out, 3 h limit).
  - A queued PR turned draft shows `Not queued: draft`; marking it ready re-queues it at the back.
    Drafts are skipped; for a PR that should stay ready for review, use the hold label instead.
  - A `Running` older than 5 h (the build died without reporting a result) is re-queued
    automatically.

### `COMMIT_SHA` runs

When `COMMIT_SHA` (full 40-char SHA) is set on an `apply` run, `dev-e2e-smoke`:

1. Takes the `smoke-test-pr-slot` lock instead of the per-venue lock (one PR-gating cluster
   at a time; manual debug runs and PR runs don't wait on each other).
2. **Claim Commit:** exits as `NOT_BUILT`, posting nothing, if another build already tested
   this SHA after this build started (manual run racing the poller, double dispatch after a
   restart).
3. Posts `pending: Running`, then creates the branch `smoke-test-<sha12>` pointing at the
   commit and deploys that, so pushes during the run can't change what is tested.
4. Posts the final status, destroys the cluster, then deletes the `smoke-test-<sha12>` branch.
   A cluster kept alive with `KEEP_ON_FAILURE=true` keeps its branch; destroy it with
   `ACTION=destroy` and the same `COMMIT_SHA` to delete the branch as well.

PR runs use `VENUE=ci` and never purge buckets (buckets are shared by every cluster on a
venue).

## Adding a New PGE

### 1. `datasets_e2e.json`

Add a new segment with the expected output datasets:

```json
{
    "datasets": {
        "dswx_hls": [...],
        "cslc_s1": [
            {"dataset": "L2_CSLC_S1", "system_version": "0.1", "count": 5}
        ]
    }
}
```

| Field | Description |
|-------|-------------|
| `dataset` | The dataset type name as stored in GRQ (e.g. `L3_DSWx_HLS`, `L2_CSLC_S1`) |
| `system_version` | The version string in the GRQ index name. For example, `"2.0"` corresponds to the index `grq_v2.0_l3_dswx_hls-*`. Check the deployed GRQ indices to find the correct value for your product. |
| `count` | Number of products expected from the test inputs |

### 2. `run_smoke_test.sh`

Add a new phase section that triggers processing for your PGE (Lambda invocation,
job submission, etc.) and calls `check_datasets_file.py` with your new segment name:

```bash
# ============================================================
# Phase N: CSLC-S1 Processing
# ============================================================
~/mozart/ops/opera-pcm/conf/sds/files/test/check_datasets_file.py \
  --crid=${crid} \
  ${TEST_DIR}/datasets_e2e.json \
  cslc_s1 \
  --max_time 3600 \
  /tmp/datasets_cslc_s1.txt
```

### 3. `check_pcm.py`

Add a test method for the new result file:

```python
def test_cslc_s1_expected_datasets(self):
    logger = logging.getLogger(__name__)
    self.check_expected("/tmp/datasets_cslc_s1.txt", logger)
```

### 4. `verify_cnm.py`

Append product ID prefixes to the `--products` argument in `run_smoke_test.sh`.

### 5. `Jenkinsfile` / `main.tf`

No changes needed — they are PGE-agnostic.

## Items to Verify Before First Run

- **Lambda function names** — The script assumes the convention
  `{project}-{venue}-{counter}-opera-pcm-{l30|s30}-data-subscriber-query-timer`.
  Verify against the actual Terraform resource names in `modules/common/`.
- **`cnm_r_topic_arn`** — Automatically provided in `smoke_test_inputs.config` via
  the `local_file` resource in `modules/common/mozart.tf`. No manual setup needed.
- **`system_version`** — Confirm the GRQ index version matches what's in
  `datasets_e2e.json` (currently `"2.0"` for DSWx-HLS).
- **Worker ASG name** — Verify the autoscaling group naming pattern matches what
  Terraform creates (expected: `{project}-{venue}-{counter}-opera-job_worker-sciflo-l3_dswx_hls`).
- **Test granule availability** — The test invokes Lambdas with
  `time=2022-01-01T01:00:00Z`. This must return valid granules from CMR for
  tiles T54PVQ (L30/L8) and T53HQV (S30/S2A).

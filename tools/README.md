<!-- Header block for project -->
<hr>

<div align="center">

<h1 align="center">OPERA PCM Tools</h1>
<!-- ☝️ Replace with your repo name ☝️ -->

</div>

<pre align="center">Useful tools for OPERA PCM testing and operations</pre>
<!-- ☝️ Replace with a single sentence describing the purpose of your repo / proj ☝️ -->

<!-- Header block for project -->

[![SLIM](https://img.shields.io/badge/Best%20Practices%20from-SLIM-blue)](https://nasa-ammos.github.io/slim/)
<!-- ☝️ Add badges via: https://shields.io e.g. ![](https://img.shields.io/github/your_chosen_action/your_org/your_repo) ☝️ -->

This repository contains several Pyton scripts that are useful in various testing and operation scenarios.

## Contents

* [Quick Start](#quick-start)
* [Changelog](#changelog)
* [FAQ](#frequently-asked-questions-faq)
* [Contributing Guide](#contributing)
* [License](#license)
* [Support](#support)
* [disp_s1_burst_db_tool.py](#disp_s1_burst_db_tool)
* [ccslc_deletion_utility.py](#ccslc_deletion_utility)

## Quick Start
This guide provides a quick way to get started with the script. 

## disp_s1_burst_db_tool.py

OPERA PCM must be installed for this tool to work.

Tool to query and analyze the DISP S1 historical burst database. The burst database file must be in the same directory as this script

The database file can be found here
https://opera-ancillaries.s3.us-west-2.amazonaws.com/opera-disp-s1-consistent-burst-ids-with-datetimes.json

    python tools/disp_s1_burst_db_tool.py --help     
    usage: disp_s1_burst_db_tool.py [-h] {list,summary,native_id,frame,burst,time_range,unique_id,simulate} ...
    
    positional arguments:
    
      {list,summary,native_id,frame,burst,time_range,unique_id,simulate}
    
        list                List all frame numbers
        summary             List all frame numbers, number of bursts, and sensing datetimes
        native_id           Print information based on native_id
        frame               Print information based on frame
        burst               Print information based on burst id.
        time_range          Print frame that are available within a time range
        unique_id           Print information based on unique_id... unique_id is combination of burst patern and acquisition time (not yet implemented)
        simulate            Simulate a historical processing run (not yet implemented)
    
    optional arguments:
      -h, --help            show this help message and exit

#### Examples: 

    python tools/disp_s1_burst_db_tool.py frame 24733                                                                                    
    Frame number:  24733
    Burst ids (27): 
    {'T093-197865-IW2', ... 'T093-197861-IW3'}
    Sensing datetimes (196): 
    ['2016-05-10T01:35:47', ... '2023-08-14T01:36:34', '2023-08-26T01:36:35', '2023-09-07T01:36:35']
    Day indices:  [0, 12, 36, 60, 84, ...2616, 2628, 2640, 2652, 2664, 2676]
    
    python tools/disp_s1_burst_db_tool.py native_id OPERA_L2_CSLC-S1_T093-197858-IW3_20231118T013640Z_20231119T073552Z_S1A_VV_v1.0 --k=20
    Burst id:  T093-197858-IW3
    Acquisition datetime:  2023-11-18 01:36:40
    Acquisition cycles:  {24733: 2748}
    Frame ids:  [24733]
    K-cycle: 2 out of 20

    python tools/disp_s1_burst_db_tool.py time_range 2016-05-01T00:00:00 2016-07-01T00:00:00
    ...
    Frame number:  46540
	Sensing datetime:  2016-05-15T15:15:45
	Burst ids (27):
	 {'T174-372316-IW2', ...'T174-372314-IW1'}
    Frame number:  46540
	Sensing datetime:  2016-06-08T15:15:46
	Burst ids (27):
	 {'T174-372316-IW2', ... 'T174-372314-IW1'}

    python tools/disp_s1_burst_db_tool.py time_range 2016-05-01T00:00:00 2016-07-01T00:00:00 | grep Sensing | wc -l
    1669

    # Validate frame 832 in the database file against real-time CMR query data
    python tools/disp_s1_burst_db_tool.py validate 832 --print-each-result=true

    # Validate all frames in the database file using a cmr survey csv file. This then creates a pickle file of that csv file in the working directory.
    python tools/disp_s1_burst_db_tool.py validate all --cmr-survey-csv cmr_survey.csv.raw.2016-07-01_to_2024-09-04.csv

    # Validate using existing CMR survey csv pickle file. This is the fastest way to validate many bursts at once.
    # all or ALL means validate all frames
    python tools/disp_s1_burst_db_tool.py validate all --all-granules-pickle cmr_survey.csv.raw.2016-07-01_to_2024-09-04.csv.pickle 

## run_disp_s1_historical_processing.py

OPERA PCM must be installed for this tool to work.

This is a stand-alone CLI application that runs the DISP S1 historical processing.
It uses the batch_procs stored in GRQ ES ```batch_proc``` index which are managed by ```pcm_batch.py``` 
which is the same as how historical processing works for R2 CSLC products.
This application, however, replaces the batch processing lambda used for R2 historical processing.

Every sleep cycle, it will query the batch_proc index for processing. If the batch_proc is ready to be processed,
 it will submit the corresponding download job.

See OPERA wiki for detailed CONOPS and use-cases of DISP-S1 historical processing.

    ./run_disp_s1_historical_processing.py --help
    usage: run_disp_s1_historical_processing.py [-h] [--verbose VERBOSE] [--sleep-secs SLEEP_SECS] [--dry-run DRY_RUN]
    
    optional arguments:
      -h, --help            show this help message and exit
      --verbose VERBOSE     If true, print out verbose information, mainly cmr queries and k-cycle calculation.
      --sleep-secs SLEEP_SECS
                            Sleep between running for a cycle in seconds
      --dry-run DRY_RUN     If true, do not submit jobs

#### Examples:
    # Dry run will print out what it will do but does not submit a job. Useful for double checking the batch_proc
    # May be good to use a quicker sleep cycle to see the results faster
    ./run_disp_s1_historical_processing.py --sleep-secs 10 --dry-run

    # Run the historical processing with a 5 minute sleep cycle. Every sleep cycle will print out to the terminal
    # and that may become verbose. If you're actually running, you'd have to wait at least 1 hr between 
    # job submissions anyway so no point in running too often.
    ./run_disp_s1_historical_processing.py --sleep-secs 300

### Phased historical processing (frames with large acquisition gaps)

A frame whose acquisitions have a multi-year hole cannot be processed as one continuous historical
run: the ministacks after the gap must start a new compressed CSLC lineage rather than continue the
one from before it. For those frames the consistent burst database is published in an annotated
variant whose `sensing_time_list` maps each sensing time to a processing-mode label:

```json
"sensing_time_list": {"2016-07-09T01:33:16": "historical_01", "2021-12-16T01:33:03": "forward_01",
                      "2025-05-29T01:32:39": "historical_02", "2026-04-06T01:32:41": "forward_02"}
```

The labels split a frame's timeline into phases. `historical_NN` blocks are whole k-set ministacks,
`forward_NN` is the sub-k remainder of the same chunk, and `no_run` marks a chunk with too few
full-coverage acquisitions to bootstrap a lineage at all. `NN` numbers the gap-separated chunk, so a
frame's first processed phase may be `historical_02` and `no_run` carries no number.

Two switches gate the capability:

1. `DISP_S1_PROCESSING_MODE_ENABLED` in `conf/settings.yaml` — the master switch, **on by
   default**. While it is off, an annotated database parses exactly like an un-annotated one and
   every phase-aware code path (this tool's phase walk, the compressed CSLC lineage bounds, the
   k-cycle evaluator guards) stays dormant. Both Mozart and Verdi must see the same settings and the
   same database file, and long-running daemons must be restarted after a change because the
   database is cached per process. With the switch on, a forward KSC whose sensing date falls inside
   one of its frame's historical or `no_run` phases is superseded by `historical_processing`:
   forward processing leaves the date to the phased historical run, on this venue or another. Keep
   it on wherever DISP-S1 runs, venues that run only forward processing included. Off is the
   legacy, un-phased behavior, which is deprecated; only a test that needs forward processing itself
   to produce historical-phase dates turns it off, as the base smoke test's forward stage does.
2. `"phased": true` on the batch proc, off by default. Without it a batch proc runs the un-phased
   walk it always has, even on an annotated database.

The master switch governs the whole venue, not one batch proc: once it is on, the compressed CSLC
lineage of an annotated frame is bounded by its phases everywhere — in the historical download, in
the k-cycle evaluator, and in this tool. A batch proc that walks an annotated frame without the
opt-in therefore stalls where its k-sets cross a phase boundary or do not line up with a lineage
that starts partway through the series, because it asks for compressed CSLCs at positions the
lineage never produces. `pcm_batch.py create` rejects both. On a venue running phased campaigns,
process annotated frames with phased batch procs.

A phased batch proc looks like a normal DISP-S1 historical one plus the opt-in:

```json
{
    "enabled": true,
    "label": "DISP-S1 gap frames",
    "processing_mode": "historical",
    "phased": true,
    "include_regions": "",
    "exclude_regions": "",
    "data_start_date": "2016-07-01T00:00:00",
    "data_end_date": "2026-04-15T00:00:00",
    "k": 15,
    "m": 3,
    "frames": [24726, 44325, 5127],
    "wait_between_acq_cycles_mins": 10,
    "job_type": "cslc_query_hist",
    "job_queue": "opera-job_worker-cslc_data_query_hist",
    "download_job_queue": "opera-job_worker-cslc_data_download_hist",
    "chunk_size": 1
}
```

Forward-phase dates are submitted to the batch proc's `download_job_queue` unless a
`forward_job_queue` is given. Submitted on its own, a `cslc_catalog_ingest` job runs on the queue its
job spec recommends, `opera-job_worker-cslc_data_download`, which every cluster deploys.

`pcm_batch.py create` also **rejects an un-phased batch proc whose k-sets would straddle a phase
boundary**. Stepping k dates at a time from the start of the series ignores the labels, so a k-set
can end up holding dates from either side of a multi-year gap — a stack the SAS refuses with
`_assert_no_large_temporal_gaps`, after the query, download and SCIFLO jobs have all run. Frames
whose record opens with a `no_run` block hit this on their very first k-set. Only the k-sets the
batch proc would actually submit are checked, so an un-phased run whose `data_end_date` stops short
of a boundary is still allowed.

`pcm_batch.py create --file` rejects a phased batch proc whose frames are not annotated or whose
`k` differs from the batch size the labels were generated for (`metadata.processing_mode_params.
batch_size`). Frames that are entirely `no_run` are accepted and complete immediately.

What the daemon does differently per phase:

* **historical** — submits one `cslc_query_hist` job per k-set, gated as before on the previous
  k-set's compressed CSLCs, except that `m` ramps from 1 again at the start of each historical
  phase. The first ministack after a gap therefore runs with no compressed CSLC inputs at all: that
  is the lineage reset, achieved without deleting anything.
* **forward** — submits one narrow-window `cslc_catalog_ingest` job per date and advances only once
  the cascade has decided that date's fate (fired, superseded, gap-blocked, or a window that has
  stopped filling). Driving forward dates from the burst database means only full-coverage dates
  are processed. While a date is waiting, the daemon reads its ingest job's status from Mozart. A
  failed ingest job starts no cascade, so the daemon submits it again once it has stayed failed for
  `forward_ingest_retry_wait_mins` (default 10, which leaves a retry rule on the cluster time to
  act first), up to `forward_ingest_retries` times per date (default 3). After that the frame goes
  to `stalled_frames` straight away.
* **no_run** — skipped whole, with one log line.

Fields the daemon writes on the batch proc document, on top of the usual progress fields:

* `frame_phases` — the phase each frame is currently in.
* `forward_inflight` — the forward date awaiting a disposition, per frame. A killed daemon resumes
  from this instead of resubmitting the date.
* `lineage_transitions` — one entry per new lineage entered, the audit trail that the compressed
  CSLC reset happened.
* `quarantined_frames` — frames whose annotations violate the labeler's contract, with the reason.
  The rest of the batch proc keeps going; the batch proc stays enabled for operator attention.
* `stalled_frames` — a forward date that has been in flight far longer than expected, or whose
  ingest job is still failed after its resubmissions (the reason names the job). The daemon
  never skips a date silently; an operator investigates and, if needed, moves the frame's cursor in
  `frame_states` by hand.

Before enabling a phased batch proc on a frame that earlier runs already touched, clean up that
frame's post-gap state (compressed CSLCs and state configs) — otherwise the block after the gap
inherits products it should not have.

### Gap reset: restarting a frame after a large gap

A time series must not be bridged across a multi-year acquisition gap. The recovery is to stop at
the gap, process the first post-gap data as fresh historical ministacks with no compressed CSLCs
from before the gap, and then continue forward. The annotated burst database already marks where
that restart is: the post-gap chunk is its own `historical_NN` phase, and the first k-set of a later
historical phase starts a new compressed CSLC lineage (`m=1`). A gap reset is therefore a phased
batch proc whose date range starts inside the gap. No ES edits and no hand-set `frame_states` are
needed.

1. **Find the restart.** Print the frame's phases from the deployed database:

   ```bash
   cd ~/mozart/ops/opera-pcm && PYTHONPATH=$PWD python - <<'EOF'
   from data_subscriber.cslc_utils import localize_disp_frame_burst_hist
   frame = localize_disp_frame_burst_hist()[0][24726]
   for phase in frame.phases:
       print(phase.label, frame.sensing_datetimes[phase.start_pos],
             frame.sensing_datetimes[phase.end_pos - 1], phase.length)
   EOF
   ```

   For frame 24726 in the 2026-10-27 database this prints `historical_01` 2016-07-09..2021-08-06
   (75), `forward_01` 2021-08-18..2021-12-16 (11), `historical_02` 2025-05-29..2026-06-18 (30),
   `forward_02` 2026-07-06..2026-10-10 (9). The restart is the first date of `historical_02`.

2. **Create the batch proc.** Use the phased batch proc above with `"frames": [24726]` and a
   `data_start_date` after the last date that precedes `historical_02` and on or before the first
   date of `historical_02` — any time in the gap, such as `"2025-01-01T00:00:00"` (24726: after
   2021-12-16T01:33:07, on or before 2025-05-29T01:32:39). `no_run` dates inside the gap are skipped
   either way. In its first poll the daemon skips every date before `data_start_date`, submits the
   first post-gap k-set with `m=1`, and records the reset in `lineage_transitions`. Later k-sets of
   the phase depend only on the reset's own compressed CSLCs, and the `forward_NN` dates then go one
   at a time.

3. **Check what `pcm_batch.py create` reports.** It accepts a `data_start_date` only where the walk
   can run from it, and its message gives the legal range when it does not:
   * one inside a k-set is rejected: the walk skips a k-set that starts before `data_start_date`
     whole, so its later dates would be lost too;
   * one that makes the walk start partway through a compressed CSLC lineage — inside a
     `forward_NN` phase, or at a later k-set of a `historical_NN` phase — is rejected: the work it
     skips is what makes the compressed CSLCs its first job needs, so the frame would never run.
     To continue a lineage that an earlier run processed, keep `data_start_date` early and preset
     the frame's cursor in `frame_states` instead (`tools/derive_phased_frame_states.py`).

   A batch proc that got past this anyway logs a warning naming `data_start_date` whenever a frame
   waits on compressed CSLCs from work it skipped.

Things to know:

* **Seasonal blackouts need nothing extra.** The database's sensing list has the blackout dates
  removed already (`metadata.blackout_file` names the file used), so a post-gap phase can span a
  winter. Frame 25278's `historical_02` is 12 dates from June–October 2025 and 3 from June–July 2026;
  its one k-set's query window spans the winter, and the query drops the blacked-out acquisitions
  inside it. The deployed `DISP_S1_BLACKOUT_DATES_S3PATH` must be the blackout file the database was
  built with. Otherwise the historical query's completeness check fails on any date that one file
  blacks out and the other does not.
* **The reset needs the master switch on and an annotated database.** A post-gap chunk with fewer
  than k full-coverage dates is labeled `no_run` and cannot be reset until a regenerated database
  has k of them.
* **An un-phased batch proc cannot reset a frame whose post-gap phase starts at a position that is
  not a multiple of k** (24726's starts at 86). `pcm_batch.py create` rejects it, because its k-sets
  could never line up with the new lineage. The start-date rules in step 3 apply to un-phased batch
  procs too; without phases the only lineage is the whole series, so an un-phased batch proc that
  starts after a frame's first date needs that frame's cursor preset in `frame_states`.
* Clean up any post-gap products earlier runs left for the frame first, as described above.

### Setting up and monitoring a phased campaign

The annotated burst database is the source of truth for what a campaign owes: its labels fix the
jobs that will be submitted and the products that must exist. These tools work from that premise.

| Tool | What it does |
| --- | --- |
| `derive_phased_frame_states.py <frames> <k>` | Emits a `frame_states` map for a new batch proc, taking the furthest cursor any previous batch proc reached per frame, naming which proc that was, and rewinding a legacy cursor that is not phase-aligned. Use this rather than hand-entering cursors. |
| `reconstruct_phased_frame_states.py <frames> <k>` | Rebuilds `frame_states` from the compressed CSLC catalog when the `batch_proc` index was not snapshotted or not restored. Conservative — it reports what completed rather than what was submitted, so it never skips work. |
| `validate_phased_frame_states.py <batch_proc.json>` | Checks every cursor in a batch proc file against the deployed burst database before you create it. A cursor inside a `historical_NN` phase must satisfy `(cursor - phase.start_pos) % k == 0`; a misaligned one quarantines the frame with a message that blames the phase rather than the cursor. |
### When a frame finishes owing products

A forward date leaves the walk as soon as its k-cycle state config reaches a **terminal**
disposition, and a no-fire is terminal. So a frame can run its whole forward block, advance to
100%, let the batch proc self-disable, and still owe every one of those products — with
`stalled_frames` empty, no failed job, and nothing else in the system saying so.

The only thing that catches it is reconciling products against what the burst database owes:
`disp_s1_campaign_status.py` reports those units as **MISSING** ("walk passed it, nothing ran,
nothing will retry"), and `check_disp_s1_phases.py` fails its forward-product assertion.

The commonest cause is now handled automatically. An acquisition that only partially covers
the frame is published to CMR anyway and the cascade writes a cycle state config for it, but
the burst database leaves such a date out of `sensing_time_list`. With
`DISP_S1_BURST_DB_EXCLUSION_ENABLED` on (the default), a date the database does not list, on
a date inside the range its CMR survey assessed, occupies no k-slot and counts as no gap —
so a from-scratch run produces the forward products directly. Dates *past* the surveyed range
are untouched: the survey never looked at them, so they remain ordinary forward work.

If a frame still ends up owing products, recovery is two steps, because the walk cannot do it
itself:

1. Fix the cause. Check `db_excluded` and `db_excluded_reason` on the blocking cycle state
   configs first — if the blocker is an unlisted acquisition and those fields are absent, the
   exclusion is switched off or the deployed database has no parseable
   `metadata.input_cmr_csv` survey range. Do **not** delete a partial state config to clear
   it: the k-window falls back to the CSLC catalog for any date with no state config, and
   that path treats whatever bursts happen to be present as complete — turning a missing
   product into a wrong one.
2. Re-drive the dates with `reevaluate_disp_s1_forward_kscs.py`, then confirm with
   `check_disp_s1_phases.py`.

### When a frame stops at a partial date past the survey

The exclusion above only reaches as far as the burst database's survey. A pass that covers part
of the frame on a date *after* it -- bursts that were never imaged, or imaged with no OPERA CSLC
produced -- still writes an incomplete cycle state config, the k-cycle rule never fires on it,
and every later k-cycle state config of the frame is held behind it as incomplete or
`gap_unresolved`. The frame makes no more forward products. Nothing fails.

If the CSLCs exist or will be produced, get them in and re-drive the date. Otherwise skip it:

    python tools/skip_disp_s1_csc.py --frame-id <frame> --date <YYYYMMDD> --reason "<why>" --by <you>
    python tools/skip_disp_s1_csc.py ... --apply

The dry run shows the date's coverage, its missing bursts and the k-cycle state configs that
will be re-evaluated. `--apply` marks the cycle state config skipped (reason, who, when), and
from then on the evaluator treats the date like one the burst database excluded: no k-slot, not
counted toward a k-boundary, not a gap. It then re-evaluates the frame's unfired k-cycle state
configs after the date one at a time, oldest first. A KSC that already fired is never touched;
a skip is refused while a fired KSC holds the date in its window, and `--unskip` is refused once a
later KSC has fired without it. `--list [--csv]` catalogs every skipped date and its reason.

A frame whose walk stopped at the date has no state configs after it to re-evaluate -- restart
the walk at the skipped date and it steps over it as a terminal no-fire.

If a run stops at a failed or timed-out re-evaluation job, finish it with `--reevaluate-only
--apply`: it leaves the CSC alone and re-evaluates the unfired KSCs after the date. The same flag
releases KSCs still held after a partial date's missing CSLCs arrived (the k-cycle evaluator's
cascade normally does that itself when the date's CSC completes). After each job the tool prints
what the KSC now says; a KSC that is complete but waiting on an earlier boundary's CCSLC set is
recomputed only by the next CCSLC-set cascade, and the tool says so.

The skip is written to the CSC document in GRQ, and the cycle evaluator carries it over whenever it
rebuilds the CSC. The CSC dataset in S3 is not rewritten, so a GRQ rebuilt from the dataset bucket
loses skips that were never carried over: keep `--list --csv` as the record and re-apply from it
(GRQ snapshots carry the skips).

The tool is meant for dates after the burst database's survey end. `disp_s1_campaign_status.py` and
`check_disp_s1_phases.py` take their forward dates from the burst database, so they never see such a
date; a skipped date *inside* the survey would show there as MISSING / "produced no product".

Deploying this to a running venue: re-import the user rules (`trigger-disp_s1_k_cycle_evaluator`
now also excludes `metadata.skipped`; the evaluator ignores a skipped CSC regardless). The new CSC
fields (`skipped`, `skip_reason`, `skipped_by`, `skipped_at`) map dynamically on the existing monthly
indices -- `skipped` lands as boolean, which is all the queries need -- until the indices roll over
or `migrate_state_config_templates.py` is run.

### Accounting for forward products

`disp_s1_forward_ledger.py` gives every forward sensing date of a set of frames one outcome --
produced, in progress, superseded, excluded, skipped, stopped, held behind a gap, waiting, or
UNEXPLAINED -- ties every L3 to its date, and checks each L3 is in GRQ, in S3 and delivered. Per
frame it reports a state and the next action (skip a date, re-drive one, retry a SCIFLO, wait).
Expected dates are the frames' cycle state configs; `--cmr` adds the dates in OPS CMR not
catalogued yet and, for a stopped date, whether its missing bursts were never imaged or imaged
with no OPERA CSLC. `--manifest` writes one row per L3 with its S3 location and files. Exit code
0 = all accounted for, 1 = something UNEXPLAINED or a product problem, 2 = frames stopped or held
behind a partial date -- so it can run as a scheduled check.

    python tools/disp_s1_forward_ledger.py --region 0 --cmr --json ledger.json --manifest l3.csv
    python tools/plot_disp_s1_forward_ledger.py ledger.json ledger.png        # anywhere with matplotlib

A frame with no forward k-cycle yet (its forward processing has not started) is accounted for from
`--since`.

A note on concurrency, because the batch proc fields make it easy to guess wrong. Within a
lineage, k-sets are sequential — each gates on the previous one's compressed CSLC. Across a gap
they are not: the first k-set of a post-gap `historical_NN` phase starts a fresh lineage, is
dependency-free, and can run alongside the tail of the phase before it. Forward dates advance the
cursor as soon as a date's state config *fires*, without waiting for its product, so a whole
forward block can be submitted in a single poll cycle and `forward_inflight` says nothing about
how many SCIFLOs are running.

| `disp_s1_campaign_status.py` | Reconciles the burst database's expectation against published products and job status, per frame and per phase. `--failures` shows only frames stuck on a failed job, with the job id; `--json` feeds the plotter; exit code 2 means something is stuck, so it can run as a scheduled health check. |
| `plot_disp_s1_campaign_status.py <status.json> <out.png>` | Renders that JSON as an acquisition timeline — one tick per sensing date, lineage starts and k-set boundaries marked — with published / running / failed / pending painted on top. Needs only matplotlib. |
| `conf/sds/files/test/check_disp_s1_phases.py --frame-id <frame> --k <k>` | Asserts a run actually took the phased path: boundaries at phase-relative positions, no products on `no_run` dates, historical-phase state configs superseded, and **every forward date produced its product**. Counts alone cannot tell a correct phased walk from a regression to the absolute grid — nor from a walk that advanced over its forward dates without submitting anything. |
| `purge_superseded_cslc_granules.py [--frame-id <frame>]` | Removes CSLC catalog entries superseded by a reprocessed granule — ASF republishes a burst under a new processing date and both versions sit in the catalog. Processing already selects the newest, so this is hygiene: the stale documents inflate granule audits and catalog-vs-DAAC reconciliation. Dry run by default; only the GRQ document goes, never the DAAC granule. |
| `reevaluate_disp_s1_forward_kscs.py --frame-id <frame>` | Re-drives forward dates the walk has already passed. Needed because a no-fire disposition is *terminal*: the walk advances over the date and cannot revisit it, and re-enabling does not help — its `cslc_catalog_ingest` is a no-op once the dataset exists, so nothing re-triggers the evaluator cascade. Use after fixing whatever caused the no-fire. |
| `disp_s1_forward_ledger.py --region <r> \| --frame-id <f> [--cmr]` | One outcome per forward sensing date (produced, in progress, excluded, skipped, stopped, held behind a gap, waiting, UNEXPLAINED), every L3 checked in GRQ, S3 and delivery, a state and next action per frame. `--json` feeds `plot_disp_s1_forward_ledger.py`; `--manifest` lists every L3's S3 files; exit 1 = UNEXPLAINED or product problem, 2 = stopped/held. Read-only. |
| `skip_disp_s1_csc.py --frame-id <frame> --date <YYYYMMDD> --reason <why>` | Skips one sensing date of a frame -- typically a partial pass after the burst database's survey end, which otherwise stops forward processing for the frame -- and re-evaluates the k-cycle state configs held behind it. The evaluator then treats the date like a burst-database exclusion. Refuses anything that would contradict a published product; `--unskip` puts a date back; `--list` catalogs skipped dates. Dry run by default. |
| `reevaluate_disp_s1_cscs.py [--frame-id <frame>] [--since YYYYMMDD]` | Re-drives the cycle evaluator on every incomplete cycle state config, recounting coverage from the CSLC documents in GRQ. Needed after a change to how coverage is counted, because a past date's CSC is otherwise only recomputed when another CSLC for that date is published. Each CSC that completes triggers its k-cycle evaluation through the normal rule. Dry run by default. |
| `backfill_cslc_dataset_metadata.py [--frame-id <frame>]` | Promotes `burst_id`, `acquisition_ts`, `sensor` and `pol` to the top level of CSLC-S1 PGE datasets published before product2dataset did so, and sets their `starttime`. The cycle evaluator reads both shapes, so this is for uniformity: queries on `metadata.burst_id` then see every CSLC. `_update_by_query` in place, idempotent, dry run by default. |
| `check_disp_s1_region_db.py [--frames <f1,f2>]` | Lists the burst-database frames the deployed region database does not cover. Those frames are stamped `region_id=UNKNOWN` and never match the `trigger-SCIFLO_L3_DISP_S1` whitelist. With `--frames`, exits 1 if any named frame is `UNKNOWN`; run it before whitelisting regions for a test. |

A k-set is only counted done once its compressed CSLC boundary has published, not when its products
appear — the next k-set gates on that boundary, so a k-set with all its products and no boundary is
exactly the state that stalls the frame behind it.

The other DISP-S1 operator tools (`disp_s1_hist_status.py`, `disp_s1_k_cycle_date_analyzer.py`,
`disp_s1_burst_db_tool.py`, `analyze_disp_s1_forward_processing_timeline.py`,
`submit_forward_for_frames.sh`, `update_disp_s1_burst_db.py`, `truncate_disp_s1_burst_db.py`)
predate phased processing and are phase-aware as of this release. Older builds report against the
absolute k-set grid, and the two `*_burst_db.py` tools rewrite `sensing_time_list` as a plain list,
which silently strips the labels.

### Forward processing from CSLC-S1 PGE output

Two producers publish `L2_CSLC_S1` datasets, and the forward cascade counts both.
`cslc_catalog_ingest` writes metadata-only datasets pointing at DAAC granules, with the burst id at
`metadata.burst_id` and the acquisition time in the dataset `starttime`. A CSLC-S1 PGE job publishes
the product itself: every published file (the `.h5`, a browse `.png`, the `.iso.xml`) is listed in
`metadata.product_s3_paths`, and the filename metadata sits on each entry of `metadata.Files`.
product2dataset also copies `burst_id`, `acquisition_ts`, `sensor` and `pol` to the top level and
sets `starttime`, but datasets published before that change carry them only per file.

The cycle evaluator matches either shape, counts VV products only, and records each dataset's `.h5`
path. After deploying a release that changes coverage counting on a venue whose CSLCs were already
published, run `reevaluate_disp_s1_cscs.py` so past dates are recounted;
`backfill_cslc_dataset_metadata.py` is optional hygiene.

The DISP-S1 smoke test proves the PGE path end to end in its "Phase 2b": it ingests the SLC behind
frame 31241's 2019-06-13 acquisition in reprocessing mode, and
`conf/sds/files/test/check_disp_s1_pge_cslc_feed.py` asserts that the resulting CSLCs complete the
frame's cycle and k-cycle state configs and produce an `L3_DISP_S1` from the local `.h5` files.

## run_disp_ni_historical_processing.py

OPERA PCM must be installed for this tool to work.

This is the DISP-NI counterpart of `run_disp_s1_historical_processing.py`. It reads the
`gslc_query_hist` batch procs in the GRQ ES `batch_proc` index, which are managed by `pcm_batch.py`,
and ignores every other job type. For each frame it walks the sensing dates of ADT's consistent GSLC
database (`DISP_NI_CBDB_S3PATH` in settings.yaml) k dates at a time and submits one
`gslc_query_hist` job per k-set. That job catalogs the k-set's NISAR GSLCs in `gslc_catalog`, keeping
only the GSLC mode and coverage the database sets for the frame (any polarization, as long as the job's
GSLCs share the one the SAS processes, e.g. DHDH and SHSH as HH), and submits one `gslc_download` job
for all k dates. The download job gathers the GSLCs (from ASF's S3 by default; downloaded and
re-uploaded with `--transfer-protocol=https`), adds the compressed GSLCs of the frame's earlier
k-sets, and submits the `SCIFLO_L3_DISP_NI_hist` job, which writes the compressed GSLC the next k-set needs. The
job gets no GUNWs: the SAS estimates the ionosphere from the GSLCs (ADT, 2026-12).

A k-set is submitted only once the compressed GSLCs of the k-sets before it are cataloged. Until
then the frame waits and `frame_blocked_since` records when it started waiting; `pcm_batch.py view`
lists blocked frames and for how long. A frame that stays blocked usually means the DISP-NI job of
its previous k-set failed and needs a rerun.

The walk is the un-phased DISP-S1 one: no phases and no blackout dates. Every k-set whose first date is before
`data_start_date` is stepped over in one poll, but the next k-set still needs those k-sets'
compressed GSLCs. So `pcm_batch.py create` rejects a `data_start_date` that falls inside a k-set or
after a frame's first k-set (unless `m` is 1). To continue a frame an earlier batch proc processed,
keep `data_start_date` early and preset the frame's cursor in `frame_states`.

The dates after a frame's last whole k-set (fewer than k, "leftover dates") are handed to forward processing
one at a time while `DISP_NI_PROCESSING_MODE_ENABLED` in settings.yaml is `true` (the default; set it to
`false` to leave them unprocessed). For each leftover date, once the compressed GSLCs of the frame's whole k-sets
are cataloged, the script submits a `gslc_catalog_ingest` job for that one date. The date's GSLC then starts the
k-cycle evaluator (see "DISP-NI forward processing" below), and the cursor moves to the next leftover date once
the evaluator has decided the date's state config: it fires a `SCIFLO_L3_DISP_NI` job, was superseded, or its
window stopped filling (no change for 30 minutes). The `SCIFLO_L3_DISP_NI` job is not waited for. A date that is
not decided after 4 hours is logged as stalled. The batch proc finishes once every frame's leftover dates
are decided; a frame with fewer than k dates has no k-set and no hand-over, as in DISP-S1 (`no_run`). The
evaluator's rules must use the same k and m as the batch proc, since the script only looks at state configs
of its own k and m.

`run_disp_ni_historical_processing.py` reads the CMR collection from `DISP_NI.GSLC_COLLECTION` in settings.yaml when
it starts, logs it ("DISP-NI takes its GSLCs from the CMR collection ..."), and sends it to every `gslc_query_hist`
job as the `--collection-shortname=...` parameter (`gslc_collection`), like the job's other flags. The setting ships as
the validated collection, `NISAR_L2_GSLC_V1`, which is also what an unset key means and the default of the
`gslc_collection` parameter for a job submitted by hand. DISP-NI processes validated GSLCs and never mixes them with
provisional ones: the two hold different granules of the same dates (other CRIDs), so the compressed GSLCs and state
configs built from one are not valid for the other. The script reads the setting only at startup, so after a change
(then `update_opera_packages` and `sds ship`) restart it. The smoke test is the one place provisional is used: it needs
more dates per frame than NISAR's validated record has, so `run_smoke_test.sh` sets `DISP_NI.GSLC_COLLECTION` from its
`disp_ni_smoke_gslc_collection` setting (a Terraform variable and a Jenkins choice, validated by default) and its restore
at the end puts the shipped value back. The forward `gslc_catalog_ingest` job reads the same setting each time it starts.

`m` follows DISP-S1: it is the maximum number of compressed GSLCs a job takes plus one, so
`"m": 6` means at most 5 (the ICS's M=5). The first k-set of a frame runs with m=1, the second with
m=2, and so on up to `m`. Set `"no_schedule_download": true` to stop the query jobs from submitting
download jobs, e.g. to test the query side alone.

The DISP-NI static ancillaries (`DISP_NI.FRAME_TO_BOUNDS_JSON`, `REFERENCE_DATE_DATABASE_JSON`,
`ALGORITHM_PARAMETERS_OVERRIDES_JSON`) must exist at the S3 paths settings.yaml names before the PGE
jobs can run.

    ./run_disp_ni_historical_processing.py --help
    usage: run_disp_ni_historical_processing.py [-h] [--verbose] [--sleep-secs SLEEP_SECS] [--dry-run]

#### Example batch proc:

    {"enabled": true, "label": "DISP-NI Historical", "processing_mode": "historical",
     "include_regions": "north_america_opera", "exclude_regions": "",
     "data_start_date": "2025-07-01T00:00:00", "data_end_date": "2026-10-01T00:00:00",
     "k": 15, "m": 6, "frames": [26410], "wait_between_acq_cycles_mins": 10,
     "job_type": "gslc_query_hist", "job_queue": "opera-job_worker-gslc_data_query_hist",
     "download_job_queue": "opera-job_worker-gslc_data_download_hist", "chunk_size": 1}

#### Examples:
    # Validate and store the batch proc
    ./pcm_batch.py create --file disp_ni_batch_proc.json

    # Dry run logs the first k-set each frame would submit, and its m, but submits nothing and
    # writes nothing to the batch procs
    ./run_disp_ni_historical_processing.py --sleep-secs 10 --dry-run

    ./run_disp_ni_historical_processing.py --sleep-secs 300

## DISP-NI forward processing

OPERA PCM must be installed for these tools to work.

Forward processing is the DISP-NI counterpart of DISP-S1's: a frame's new GSLC, dated after the last date of ADT's
consistent GSLC database (CBDB), is processed once its k-date window is complete. It has three parts.

- `gslc_catalog_ingest` (job, run by a timer every 60 minutes with a 60 minute window, or by hand) queries CMR for NISAR GSLCs of the frames in the CBDB, in each frame's mode and coverage,
  and publishes one metadata-only `L2_GSLC_NI` dataset per GSLC that GRQ does not have yet. Parameters:
  `frame_ids` (comma separated, every CBDB frame if empty), `start_date` and `end_date`, `use_temporal`
  (query by sensing time instead of revision time, e.g. to catalog older dates; default false) and `native_id`
  (one granule, which replaces the dates).
  Each new `L2_GSLC_NI`, and each new compressed GSLC, starts the evaluator through the
  `trigger-disp_ni_k_cycle_evaluator` and `trigger-disp_ni_k_cycle_evaluator_on_cgslc` rules.
- `disp_ni_k_cycle_evaluator` (job, `k` and `m` defaults 15 and 6) decides which dates form a k-set window,
  writes one `disp_ni-kcycle-state-config` dataset per date and cascades to later dates waiting on it. A state
  config with `is_complete` and `compressed_gslc_final` true and no `superseded_by` starts
  `SCIFLO_L3_DISP_NI` through `trigger-SCIFLO_L3_DISP_NI`. A frame with fewer than k dates is not run; a date
  the CBDB lists is a window slot even before its GSLC is ingested; a GSLC dated on the newest compressed GSLC's
  last date is dropped from the job's inputs (the SAS counts it already); the job gets GUNWs for each two
  consecutive dates or none, which is what the PGE accepts.
- `SCIFLO_L3_DISP_NI` (job, forward) runs the PGE with `forward` processing and
  saves a compressed GSLC on every k-th date after the latest one.

`run_disp_ni_forward_serial.py` drives the smoke test's forward stage, one frame at a time (see
`cluster_provisioning/dev-e2e-pge-DISP_NI/run_smoke_test.sh` with `disp_ni_smoke_forward=true`). It is not a
production tool: real forward GSLCs arrive a few days apart and the timer ingests them.

    ./run_disp_ni_forward_serial.py --mozart-ip <ip> --job-release <release> --plan <forward plan> \
        --frame-id 26410 --phase after_walk

The plan is written by `cluster_provisioning/dev-e2e-pge-DISP_NI/make_smoke_inputs.py --forward`.

#### Example: catalog a frame's GSLCs by hand
    # Submit from Figaro or the Mozart API: job-gslc_catalog_ingest
    frame_ids=26410  start_date=2026-10-11T00:00:00Z  end_date=2026-12-02T23:59:59Z  use_temporal=true

## download_from_daac.py

OPERA PCM must be installed for this tool to work.

This is a stand-alone CLI application that copies over DISP-S1 products from the ASF DAAC to an existing OPERA S3 bucket.
The use-case is to backfill expired products in the INT S3 bucket but there may be other use-cases. 
While this code isn't yet generalized to copy from any S3 resource to another or to a local dir or local dir to S3, etc, 
those features can be easily be implemented. The code is written in a bit more generalized way than necessary for this one known use-case.

It's highly recommended to run dry-run before actually performing the copies. There is no undo.

Copying one ~300MB .nc DISP-S1 file takes about 3 seconds. This tool currently copies only the .nc file - .xml, .png, etc are not copied. If those are needed, they can be added easily.

    ./download_from_daac.py --help
    usage: download_from_daac.py [-h] [--verbose] [--dry-run] [--daac-endpoint {UAT,OPS}] --s3-destination S3_DESTINATION --frame-list-file FRAME_LIST_FILE --product-version PRODUCT_VERSION
    
    optional arguments:
      -h, --help            show this help message and exit
      --verbose             If set, print out verbose information.
      --dry-run             If set, do not actually copy any files.
      --daac-endpoint {UAT,OPS}
                            CMR endpoint venue
      --s3-destination S3_DESTINATION
                            S3 bucket name and path to write files to. e.g s3://opera-int-rs-pop1/products/DISP_S1/
      --frame-list-file FRAME_LIST_FILE
                            Text file containing DISP-S1 frame numbers to copy over. They can be separated by commas and/or newlines. e.g '8882, 33039', etc
      --product-version PRODUCT_VERSION
                            Product version to search for. e.g. 0.8, 0.9, etc

#### Examples:
    # Dry run will print out what it will do but does not copy any files. Useful for double checking the frame list
    ./download_from_daac.py --daac-endpoint=UAT --s3-destination=s3://opera-int-rs-pop1/products/DISP_S1/ --frame-list-file=frame_list.txt --product-version=0.9 --dry-run > dry.log

    # Actually copy the files from the ASF UAT DAAC to the OPERA S3 bucket
    ./download_from_daac.py --daac-endpoint=UAT --s3-destination s3://opera-int-rs-pop1/products/DISP_S1/ --frame-list-file=frame_list.txt --product-version=0.9

    # Copy from OPS instead of UAT, product version 1.0 instead of 0.9
    ./download_from_daac.py --daac-endpoint=OPS --s3-destination s3://opera-int-rs-pop1/products/DISP_S1/ --frame-list-file=frame_list.txt --product-version=1.0

    # Example of a frame_list.txt file (you can mix comma-separated or new lines)
    8882, 33039, 33040
    33041, 33042
    33043

## dist_s1_burst_db_tool.py
OPERA PCM must be installed for this tool to work.

Tool to query and analyze the DIST-S1 burst database parquet file. The parquet file must be specified or can be automatically retrieved from the OPERA S3 bucket if running from a deployed cluster.

The database file can be found here: s3://opera-ancillaries/dist_s1/mgrs_burst_lookup_table-2025-02-19.parquet

    python tools/dist_s1_burst_db_tool.py --help
    usage: dist_s1_burst_db_tool.py [-h] [--verbose VERBOSE] [--db-file DB_FILE] [--no-geometry] {list,summary,native_id,tile_id,burst_id} ...
    
    positional arguments:
      {list,summary,native_id,tile_id,burst_id}
        list                List all tile numbers
        summary             List all tile numbers, number of products and their bursts
        native_id           Print information based on native_id
        tile_id             Print information based on tile
        burst_id            Print information based on burst id.
        trigger_granules    Run the list of granules through the triggering logic. Listed by increasing latest acquisition time.
    
    optional arguments:
      -h, --help            show this help message and exit
      --verbose VERBOSE     If true, print out verbose information.
      --db-file DB_FILE     Specify the DIST-S1 burst database parquet file on the local file system instead of using the standard one in S3 ancillary
      --no-geometry         Do not print burst geometry information. This speeds up this tool significantly.

#### Examples:

native_id example

    python tools/dist_s1_burst_db_tool.py --db-file=mgrs_burst_lookup_table-2025-02-19.parquet native_id OPERA_L2_RTC-S1_T064-135520-IW1_20250614T015042Z_20250622T152306Z_S1A_30_v1.0
    
    Burst id:  T064-135520-IW1
    Acquisition datetime:  20250614T015042Z
    Acquisition index:  348
    Product IDs:  {'11SMU_0', '11SLU_0', '11SLT_0', '11SMT_0'}
    --product-id-time:  11SMU_0,20250614T015042Z
    --product-id-time:  11SLU_0,20250614T015042Z
    --product-id-time:  11SLT_0,20250614T015042Z
    --product-id-time:  11SMT_0,20250614T015042Z
    Burst geometry minx, miny, maxx, maxy:  (-118.896936, 34.007766, -117.929224, 34.350227)

Trigger list of granules, non-complete tiles, and view all granules used for each triggered product

    python tools/dist_s1_burst_db_tool.py --db-file=mgrs_burst_lookup_table-2025-02-19.parquet --no-geometry trigger_granules cmr_survey_rtc_june1_to_june30_2025.csv --tile-to-trigger=35XMK

    product_id='35XMK_19_347' 2025-06-08 06:15:28 product.used_bursts=10 product.possible_bursts=14
    RTC granules: ['OPERA_L2_RTC-S1_T154-329223-IW1_20250608T061528Z', 'OPERA_L2_RTC-S1_T154-329222-IW1_20250608T061525Z', 'OPERA_L2_RTC-S1_T154-329221-IW2_20250608T061523Z', 'OPERA_L2_RTC-S1_T154-329221-IW1_20250608T061522Z', 'OPERA_L2_RTC-S1_T154-329220-IW2_20250608T061520Z', 'OPERA_L2_RTC-S1_T154-329220-IW1_20250608T061519Z', 'OPERA_L2_RTC-S1_T154-329219-IW2_20250608T061518Z', 'OPERA_L2_RTC-S1_T154-329219-IW1_20250608T061517Z', 'OPERA_L2_RTC-S1_T154-329218-IW2_20250608T061515Z', 'OPERA_L2_RTC-S1_T154-329218-IW1_20250608T061514Z']

    product_id='35XMK_22_347' 2025-06-09 15:05:30 product.used_bursts=15 product.possible_bursts=17
    RTC granules: ['OPERA_L2_RTC-S1_T174-372076-IW3_20250609T150530Z', 'OPERA_L2_RTC-S1_T174-372076-IW2_20250609T150529Z', 'OPERA_L2_RTC-S1_T174-372075-IW2_20250609T150526Z', 'OPERA_L2_RTC-S1_T174-372074-IW2_20250609T150523Z', 'OPERA_L2_RTC-S1_T174-372075-IW3_20250609T150527Z', 'OPERA_L2_RTC-S1_T174-372074-IW3_20250609T150524Z', 'OPERA_L2_RTC-S1_T174-372073-IW3_20250609T150522Z', 'OPERA_L2_RTC-S1_T174-372073-IW2_20250609T150521Z', 'OPERA_L2_RTC-S1_T174-372072-IW3_20250609T150519Z', 'OPERA_L2_RTC-S1_T174-372072-IW2_20250609T150518Z', 'OPERA_L2_RTC-S1_T174-372071-IW3_20250609T150516Z', 'OPERA_L2_RTC-S1_T174-372071-IW2_20250609T150515Z', 'OPERA_L2_RTC-S1_T174-372070-IW3_20250609T150513Z', 'OPERA_L2_RTC-S1_T174-372070-IW2_20250609T150512Z', 'OPERA_L2_RTC-S1_T174-372069-IW3_20250609T150511Z']

    product_id='35XMK_19_348' 2025-06-20 06:15:27 product.used_bursts=10 product.possible_bursts=14
    RTC granules: ['OPERA_L2_RTC-S1_T154-329223-IW1_20250620T061527Z', 'OPERA_L2_RTC-S1_T154-329222-IW1_20250620T061524Z', 'OPERA_L2_RTC-S1_T154-329221-IW2_20250620T061522Z', 'OPERA_L2_RTC-S1_T154-329221-IW1_20250620T061521Z', 'OPERA_L2_RTC-S1_T154-329220-IW2_20250620T061520Z', 'OPERA_L2_RTC-S1_T154-329220-IW1_20250620T061519Z', 'OPERA_L2_RTC-S1_T154-329219-IW2_20250620T061517Z', 'OPERA_L2_RTC-S1_T154-329219-IW1_20250620T061516Z', 'OPERA_L2_RTC-S1_T154-329218-IW2_20250620T061514Z', 'OPERA_L2_RTC-S1_T154-329218-IW1_20250620T061513Z']

    product_id='35XMK_22_348' 2025-06-21 15:05:29 product.used_bursts=15 product.possible_bursts=17
    RTC granules: ['OPERA_L2_RTC-S1_T174-372076-IW3_20250621T150529Z', 'OPERA_L2_RTC-S1_T174-372076-IW2_20250621T150528Z', 'OPERA_L2_RTC-S1_T174-372075-IW2_20250621T150525Z', 'OPERA_L2_RTC-S1_T174-372074-IW2_20250621T150523Z', 'OPERA_L2_RTC-S1_T174-372075-IW3_20250621T150526Z', 'OPERA_L2_RTC-S1_T174-372074-IW3_20250621T150524Z', 'OPERA_L2_RTC-S1_T174-372073-IW3_20250621T150521Z', 'OPERA_L2_RTC-S1_T174-372073-IW2_20250621T150520Z', 'OPERA_L2_RTC-S1_T174-372072-IW3_20250621T150518Z', 'OPERA_L2_RTC-S1_T174-372072-IW2_20250621T150517Z', 'OPERA_L2_RTC-S1_T174-372071-IW3_20250621T150515Z', 'OPERA_L2_RTC-S1_T174-372071-IW2_20250621T150514Z', 'OPERA_L2_RTC-S1_T174-372070-IW3_20250621T150513Z', 'OPERA_L2_RTC-S1_T174-372070-IW2_20250621T150512Z', 'OPERA_L2_RTC-S1_T174-372069-IW3_20250621T150510Z']

## ccslc_deletion_utility.py

OPERA PCM must be installed for this tool to work.

A utility for selective deletion of CCSLC (Compact Copied SLC) data to enable DISP-S1 reprocessing of specific frames. This tool is especially useful in workflows where certain data needs to be regenerated due to processing errors, updates in algorithms, or partial data corruption.

**Features:**
- Multiple selection criteria (frame IDs, date ranges, burst IDs, granule IDs)
- Dry-run mode to preview deletions
- Comprehensive logging and input validation
- Safe deletion with confirmation prompts
- Integration with existing OPERA data management systems

    python tools/ccslc_deletion_utility.py --help
    usage: ccslc_deletion_utility.py [-h] [--dry-run] [--verbose] {frames,date-range,bursts,granules} ...

#### Examples:

Delete CCSLC data for specific frames (dry-run first):
```bash
python tools/ccslc_deletion_utility.py frames --frame-ids 10859,10860 --dry-run
python tools/ccslc_deletion_utility.py frames --frame-ids 10859,10860
```

Delete CCSLC data within a date range:
```bash
python tools/ccslc_deletion_utility.py date-range --start-date 2023-01-01 --end-date 2023-01-31 --dry-run
```

Delete CCSLC data for specific burst IDs:
```bash
python tools/ccslc_deletion_utility.py bursts --burst-ids T175-374393-IW1,T175-374394-IW1 --dry-run
```

Delete CCSLC data for specific granule IDs:
```bash
python tools/ccslc_deletion_utility.py granules --granule-ids "OPERA_L2_COMPRESSED-CSLC-S1_F10859_T175-374393-IW1_20230101T000000Z_20230101T000000Z_20230131T000000Z_20230201T120000Z_VV_v1.0" --dry-run
```

For detailed documentation, see [CCSLC_DELETION_UTILITY_README.md](CCSLC_DELETION_UTILITY_README.md).

## populate_cmr_rtc_cache.py

OPERA PCM must be installed for this tool to work.

Tool to populate the GRQ ElasticSearch `cmr_rtc_cache` index with RTC granules from a CMR survey CSV file. This cache is used by the DIST-S1 triggering system to quickly query for available RTC granules without having to make real-time CMR queries.

The script parses RTC granule IDs from the CSV file, breaks down the granule IDs into metadata (burst_id, acquisition timestamp, acquisition cycle, etc), and stores them into `cmr_rtc_cache` If that store doesn't exist, it will be automatically created. DIST-S1 burst database pickle file is not required but will speed up the process if provided.

    python tools/populate_cmr_rtc_cache.py --help
    usage: populate_cmr_rtc_cache.py [-h] [--verbose] [--db-file DB_FILE] csv_file
    
    positional arguments:
      csv_file              Path to the CMR survey CSV file (e.g., cmr_survey.csv.raw.csv)
    
    optional arguments:
      -h, --help            show this help message and exit
      --verbose, -v         Enable verbose logging
      --db-file DB_FILE     Path to the DIST-S1 burst database pickle file

#### Examples:

    # Populate cache using default DIST-S1 database location
    python tools/populate_cmr_rtc_cache.py cmr_survey.csv.raw.2024-01-01_to_2024-2-28.csv

    # Populate cache with verbose logging
    python tools/populate_cmr_rtc_cache.py --verbose cmr_survey.csv.raw.2024-01-01_to_2024-2-28.csv

    # Populate cache using a specific DIST-S1 database file
    python tools/populate_cmr_rtc_cache.py --db-file mgrs_burst_lookup_table-2025-02-19.parquet cmr_survey.csv.raw.2024-01-01_to_2024-2-28.csv
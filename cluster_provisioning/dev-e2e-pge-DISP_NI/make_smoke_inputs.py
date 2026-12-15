#!/usr/bin/env python
"""Write the DISP-NI smoke test's batch proc and expected dataset counts for a given k, m and maximum
number of k-sets.

The smoke test walks each of its frames through its k-sets in order: each k-set waits on the compressed
GSLCs of the ones before it (up to m-1 of them) and then runs with them. The frames walk side by side
in one batch proc, as in production, where the walker takes each frame k dates at a time until the frame
has fewer than k dates left. So a frame's number of k-sets is its dates // k, at most --max-k-sets.

The batch proc's data_end_date is set right after the last date of the frame whose last k-set ends
latest, so every frame gets to walk its full number of k-sets. A frame whose next k-set would also end
before that date would walk further than expected, and the script refuses it.

Per ICS 2.6.2 the first k-set publishes k-1 L3_DISP_NI products (its first date is the reference) and
every later one k, each k-set publishing one compressed GSLC. The counts are written per frame and
k-set, as f<frame>_k_set_1 ... f<frame>_k_set_<n>, each the frame's running total after that k-set.
It also prints, for run_smoke_test.sh, "k_sets <frame> <n>" lines giving each frame's number of k-sets.

With --forward the frame database is cut for the forward stage instead (see forward_main): each frame keeps
2 whole k-sets and a tail that differs per frame, so the real GSLCs after the cut are forward dates, and
the expected result of every forward date is computed from the evaluator's rules.
"""

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta

# data_subscriber is importable on mozart (the smoke test runs from the opera-pcm checkout, as the repo's tests do)
from data_subscriber.gslc.disp_ni_rotation import compute_pending_boundaries

FORWARD_K_SETS = 2   # whole k-sets each frame keeps in the forward smoke test's frame database

# What each frame of the forward stage exercises. Positions are indexes into ADT's list of the frame's dates.
#   leftovers: ADT positions kept after the 2 whole k-sets, which the historical script hands to forward
#   left_out:  ADT positions inside the kept range that the cut leaves out on purpose
#   keep:      cut to this many dates in all, so the frame has no whole k-set (None: keep 2 k-sets and the tail)
#   extra:     dates of real GSLCs after ADT's last date for the frame, found in CMR on 2026-12-08
FORWARD_FRAMES = {
    26410: {"leftovers": [10, 11], "left_out": [], "script": "during_walk"},
    13217: {"leftovers": [], "left_out": [], "script": "late_date"},
    8109: {"leftovers": [10, 12], "left_out": [11], "script": "left_out"},
    60: {"keep": "k-1", "script": "short_frame", "extra": ["20261012"]},
}


def ymd(timestamp: str) -> str:
    return timestamp[:10].replace("-", "")


@dataclass
class Config:
    """What the evaluator's state config for a date came to, as far as the smoke test checks it."""
    date: str
    is_complete: bool
    final: bool
    fires: bool
    save: bool
    superseded: str | None
    db_excluded: bool
    dates_complete: int
    window: list[str]
    compressed_last_dates: list[str]
    n_gslc_in: int | None    # GSLCs the job gets, after the ones dated on a compressed GSLC's last date are dropped


class ForwardSim:
    """The evaluator's rules (data_subscriber/gslc/disp_ni_k_cycle_evaluator.py) over dates alone.

    Used to compute the forward smoke test's expectations: for each date of a frame, in the order the test
    ingests them, whether its job fires, whether it saves a compressed GSLC, and what it is given. Jobs are
    taken to finish (and publish their compressed GSLC) before the next ingest step, which the smoke test
    waits for. tests/unit/data_subscriber/test_disp_ni_k_cycle_evaluator.py checks this against the real evaluator.
    """

    def __init__(self, k: int, m: int, cbdb_dates: list[str]):
        self.k, self.m = k, m
        self.cbdb = list(cbdb_dates)
        self.n_whole = len(self.cbdb) // k
        self.historical = self.cbdb[:self.n_whole * k]
        self.historical_boundaries = self.historical[k - 1::k]
        self.listed = set(self.cbdb)
        self.known = set()         # forward dates ingested
        self.published = set()     # last dates of the compressed GSLCs published
        self.historical_done = False
        self.configs: dict[str, Config] = {}
        self._job_published = set()

    def excluded(self, date):
        return date not in self.listed and bool(self.cbdb) and date <= self.cbdb[-1]

    def sequence(self):
        listed = self.cbdb if self.n_whole else []
        return sorted(date for date in set(listed) | self.known if not self.excluded(date))

    def evaluate(self, date) -> Config:
        k, m = self.k, self.m
        sequence = self.sequence()
        if date in sequence:
            index = sequence.index(date)
            window = sequence[max(0, index - (k - 1)):index + 1]
        else:
            window = [d for d in sequence if d < date][-(k - 1):]

        have = self.known | (set(self.historical) if self.historical_done else set())
        found = [d for d in window if d in have]
        is_complete = len(window) == k and len(found) == k

        prior = sorted(d for d in self.published if d < date)
        used = prior[-(m - 1):] if m > 1 else []
        pending = compute_pending_boundaries(sequence, self.historical_boundaries, self.published, k, m, date)

        if prior:
            count = len([d for d in sequence if max(prior) < d <= date])
            save = count > 0 and count % k == 0
        else:
            save = date in sequence and (sequence.index(date) + 1) % k == 0

        superseded = None
        if date in self.listed and (date in self.historical or not self.n_whole):
            superseded = "historical_processing"
        if superseded:
            save = False
        elif save and date in self.published:
            superseded, save = "existing_cgslc", False

        final = is_complete and not pending
        n_gslc_in = None
        if is_complete:
            # Every GSLC dated on a compressed GSLC's last date is dropped, as DISP-S1 does. Usually that is one, but a
            # date that arrives out of order saves a compressed GSLC inside a later window, which then holds two
            n_gslc_in = k - len([d for d in window if d in used])
        return Config(date, is_complete, final, final and superseded is None, save, superseded,
                      self.excluded(date), len(found), window, used, n_gslc_in)

    def evaluate_date(self, date, force=False):
        existing = self.configs.get(date)
        if existing is not None and (existing.final or (existing.is_complete and not force)):
            return
        self.configs[date] = self.evaluate(date)

    def reevaluate_non_final(self, after=None):
        """The evaluator's cascade: re-evaluate the state configs that have not fired, oldest first."""
        for date in sorted(self.configs):
            config = self.configs[date]
            if config.final or config.superseded or (after is not None and date <= after):
                continue
            self.evaluate_date(date, force=True)

    def publish_compressed_gslcs(self):
        """Every job that fired and saves a compressed GSLC finishes: publish it, and re-check the frame."""
        while True:
            new = [d for d, c in sorted(self.configs.items())
                   if c.fires and c.save and d not in self._job_published]
            if not new:
                return
            for date in new:
                self._job_published.add(date)
                self.published.add(date)
                self.reevaluate_non_final()

    def finish_historical_run(self):
        """The historical walk's k-sets finish: their GSLCs are cataloged and their compressed GSLCs published."""
        self.historical_done = True
        for boundary in self.historical_boundaries:
            self.published.add(boundary)
            self.reevaluate_non_final()
        self.publish_compressed_gslcs()

    def ingest(self, dates):
        """One gslc_catalog_ingest job for these dates, and everything it sets off."""
        dates = sorted(date for date in dates if date not in self.known)
        for date in dates:
            # A frame's no_run dates are never ingested
            if not self.n_whole and date in self.listed:
                continue
            self.known.add(date)
        for date in dates:
            self.evaluate_date(date)
            self.reevaluate_non_final(after=date)
        self.publish_compressed_gslcs()

    @property
    def fired(self):
        return [d for d, c in sorted(self.configs.items()) if c.fires]

    @property
    def saved(self):
        return [d for d, c in sorted(self.configs.items()) if c.fires and c.save]


@dataclass
class FramePlan:
    frame_id: int
    cbdb: list[str]                      # the cut frame database's dates, YYYYMMDD
    cut_timestamps: list[str]            # the same, as ADT lists them
    leftovers: list[str]                 # CBDB dates after the whole k-sets, handed over by the historical script
    left_out: list[str]                  # dates the cut leaves out on purpose, inside its range
    real: list[str]                      # real GSLC dates after the cut
    steps: list[dict] = field(default_factory=list)
    sim: ForwardSim = None


def build_frame_plan(frame_id: int, adt_timestamps: list[str], k: int, m: int) -> FramePlan:
    """Cut a frame's ADT dates for the forward smoke test and script its ingests."""
    spec = FORWARD_FRAMES[frame_id]
    adt = [ymd(t) for t in sorted(adt_timestamps)]
    n_whole_dates = FORWARD_K_SETS * k

    if spec.get("keep") == "k-1":
        kept_positions = list(range(k - 1))
        leftovers, left_out_positions = [], []
        last_position = k - 2
    else:
        if len(adt) < n_whole_dates + 1:
            sys.exit(f"ERROR: frame {frame_id} has {len(adt)} dates, fewer than the {n_whole_dates + 1} the forward "
                     f"smoke test needs at k={k}")
        kept_positions = list(range(n_whole_dates)) + spec["leftovers"]
        leftovers = [adt[p] for p in spec["leftovers"]]
        left_out_positions = spec["left_out"]
        last_position = max(kept_positions)
        if len(spec["leftovers"]) >= k:
            sys.exit(f"ERROR: frame {frame_id} would keep {len(spec['leftovers'])} leftover dates, which is a whole "
                     f"k-set at k={k}")

    real = adt[last_position + 1:] + spec.get("extra", [])
    plan = FramePlan(frame_id=frame_id, cbdb=[adt[p] for p in kept_positions],
                     cut_timestamps=[sorted(adt_timestamps)[p] for p in kept_positions], leftovers=leftovers,
                     left_out=[adt[p] for p in left_out_positions], real=real)
    plan.sim = ForwardSim(k, m, plan.cbdb)
    script_frame(plan, spec["script"], k)
    return plan


def script_frame(plan: FramePlan, script: str, k: int):
    """The order the forward smoke test ingests a frame's dates, and what that exercises.

    Each step is one gslc_catalog_ingest job: who runs it (the historical script for leftover dates, the forward
    driver for the rest) and its dates. The driver does not wait for a step of phase "during_walk"."""
    sim, real = plan.sim, plan.real
    steps = []

    def step(who, dates, phase="after_walk"):
        steps.append({"who": who, "dates": list(dates), "phase": phase})
        sim.ingest(dates)

    def hand_over_leftovers():
        for date in plan.leftovers:
            step("walker", [date])

    if script == "during_walk":
        # The first date after the cut arrives while the walker is still on the k-sets: it waits for the compressed
        # GSLCs, then for the leftover dates, and fires after the hand-over
        step("driver", [real[0]], phase="during_walk")
        sim.finish_historical_run()
        hand_over_leftovers()
        for date in real[1:]:
            step("driver", [date])
        # A date of a whole k-set ingested again is superseded and makes no product
        step("driver", [plan.cbdb[6]])
    elif script == "late_date":
        sim.finish_historical_run()
        # Catch-up: four dates in one ingest job, then two in another
        step("driver", real[0:4])
        step("driver", real[4:6])
        for date in real[6:9]:
            step("driver", [date])
        # The 10th arrives after the 11th
        step("driver", [real[10]])
        step("driver", [real[9]])
        for date in real[11:]:
            step("driver", [date])
    elif script == "left_out":
        sim.finish_historical_run()
        hand_over_leftovers()
        # A date the CBDB leaves out on purpose, which NISAR did publish
        for date in plan.left_out:
            step("driver", [date])
        for date in real:
            step("driver", [date])
    elif script == "short_frame":
        sim.finish_historical_run()
        for date in real:
            step("driver", [date])
    else:
        raise ValueError(script)
    plan.steps = steps


def forward_counts(plan: FramePlan, k: int) -> dict:
    """The frame's expected L3_DISP_NI and compressed GSLC totals after its whole smoke test."""
    historical_l3 = FORWARD_K_SETS * k - 1 if plan.sim.n_whole else 0
    return {"L3_DISP_NI": historical_l3 + len(plan.sim.fired),
            "L2_GSLC_COMPRESSED": plan.sim.n_whole + len(plan.sim.saved)}


def forward_main(args, k: int):
    with open(args.frame_db) as f:
        source = json.load(f)
    frame_db = source["data"]

    plans = {}
    for frame_id in args.frame_ids:
        if frame_id not in FORWARD_FRAMES:
            sys.exit(f"ERROR: the forward smoke test has no script for frame {frame_id}; it knows "
                     f"{sorted(FORWARD_FRAMES)}")
        plans[frame_id] = build_frame_plan(frame_id, frame_db[str(frame_id)]["sensing_time_list"], k, args.m)

    # The cut frame database: each frame's mode and coverage, and only the dates kept
    cut = {"metadata": dict(source["metadata"], description=(
        "DISP-NI forward smoke test frame database: " + str(sorted(plans)) + ", each cut to its first " +
        f"{FORWARD_K_SETS} whole k-sets of k={k} and the tail run_smoke_test.sh lists, from the smoke test's frame database.")),
        "data": {str(frame_id): {"common_mode": frame_db[str(frame_id)]["common_mode"],
                                 "common_coverage": frame_db[str(frame_id)]["common_coverage"],
                                 "sensing_time_list": plan.cut_timestamps}
                 for frame_id, plan in plans.items()}}
    with open(args.out_frame_db, "w") as f:
        json.dump(cut, f, indent=4)

    # The walker's whole k-sets and leftover dates all end by the last date any frame keeps
    last = max(datetime.fromisoformat(max(p.cut_timestamps)) for p in plans.values())
    data_end_date = last + timedelta(days=1)
    with open(args.batch_proc) as f:
        batch_proc = json.load(f)
    batch_proc.update(k=k, m=args.m, frames=list(args.frame_ids),
                      data_end_date=data_end_date.strftime("%Y-%m-%dT%H:%M:%S"))
    with open(args.out_batch_proc, "w") as f:
        json.dump(batch_proc, f, indent=4)

    def counts(frame_id, l3, compressed):
        return [{"dataset": "L3_DISP_NI", "metadata.frame_id": frame_id, "count": l3},
                {"dataset": "L2_GSLC_COMPRESSED", "metadata.frame_id": frame_id, "count": compressed}]

    datasets = {}
    for frame_id, plan in plans.items():
        if plan.sim.n_whole:
            for i in range(1, plan.sim.n_whole + 1):
                datasets[f"f{frame_id}_k_set_{i}"] = counts(frame_id, i * k - 1, i)
        totals = forward_counts(plan, k)
        datasets[f"f{frame_id}_forward"] = counts(frame_id, totals["L3_DISP_NI"], totals["L2_GSLC_COMPRESSED"])
    with open(args.out_datasets, "w") as f:
        json.dump({"datasets": datasets}, f, indent=4)

    forward_plan = {"k": k, "m": args.m, "label": batch_proc.get("label"), "frames": {
        str(frame_id): {
            "cbdb": plan.cbdb, "leftovers": plan.leftovers, "left_out": plan.left_out, "real": plan.real,
            "k_sets": plan.sim.n_whole, "steps": plan.steps,
            "expected": {date: {"fires": c.fires, "save": c.save, "superseded": c.superseded,
                                "db_excluded": c.db_excluded, "dates_complete": c.dates_complete,
                                "is_complete": c.is_complete, "window": c.window,
                                "n_compressed": len(c.compressed_last_dates),
                                "compressed_last_dates": c.compressed_last_dates, "n_gslc_in": c.n_gslc_in}
                         for date, c in sorted(plan.sim.configs.items())},
            "expected_counts": forward_counts(plan, k),
        } for frame_id, plan in plans.items()}}
    with open(args.out_forward_plan, "w") as f:
        json.dump(forward_plan, f, indent=4)

    for frame_id, plan in plans.items():
        print(f"k_sets {frame_id} {plan.sim.n_whole}")
        totals = forward_counts(plan, k)
        print(f"frame {frame_id}: {len(plan.cbdb)} CBDB dates ({plan.sim.n_whole} whole k-sets, "
              f"{len(plan.leftovers)} leftover, {len(plan.left_out)} left out), {len(plan.real)} real dates after; "
              f"{len(plan.sim.fired)} forward jobs fire, {len(plan.sim.saved)} save a compressed GSLC; expect "
              f"{totals['L3_DISP_NI']} L3_DISP_NI and {totals['L2_GSLC_COMPRESSED']} compressed GSLCs")
    print(f"data_end_date {batch_proc['data_end_date']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--k", type=int, required=True)
    ap.add_argument("--m", type=int, required=True)
    ap.add_argument("--max-k-sets", type=int, required=True, help="most k-sets the walk processes per frame")
    ap.add_argument("--frame-ids", type=int, nargs="+", required=True)
    ap.add_argument("--frame-db", required=True, help="DISP-NI frame database the smoke test deploys")
    ap.add_argument("--batch-proc", required=True, help="batch proc to start from")
    ap.add_argument("--out-batch-proc", required=True)
    ap.add_argument("--out-datasets", required=True, help="expected counts, in check_datasets_file.py's format")
    ap.add_argument("--forward", action="store_true",
                    help="cut the frame database for the forward stage and write its plan (needs --out-frame-db "
                         "and --out-forward-plan); --max-k-sets is not used")
    ap.add_argument("--out-frame-db", help="with --forward, the cut frame database to deploy")
    ap.add_argument("--out-forward-plan", help="with --forward, the plan the forward driver and checks read")
    args = ap.parse_args()

    k = args.k
    if k < 1 or args.m < 2 or args.max_k_sets < 2:
        sys.exit(f"ERROR: k={k}, m={args.m}, max k-sets={args.max_k_sets}: the smoke test needs k >= 1, m >= 2 and "
                 f"at least 2 k-sets, so that a later k-set waits on an earlier one's compressed GSLC")

    if args.forward:
        if not (args.out_frame_db and args.out_forward_plan):
            sys.exit("ERROR: --forward needs --out-frame-db and --out-forward-plan")
        forward_main(args, k)
        return

    with open(args.frame_db) as f:
        frame_db = json.load(f)["data"]
    dates, k_sets = {}, {}
    for frame_id in args.frame_ids:
        dates[frame_id] = sorted(datetime.fromisoformat(t) for t in frame_db[str(frame_id)]["sensing_time_list"])
        k_sets[frame_id] = min(len(dates[frame_id]) // k, args.max_k_sets)
        if k_sets[frame_id] < 2:
            sys.exit(f"ERROR: frame {frame_id} has {len(dates[frame_id])} dates in {args.frame_db}, fewer than the "
                     f"{2 * k} that 2 k-sets of k={k} need")

    data_end_date = max(frame_dates[k_sets[frame_id] * k - 1]
                        for frame_id, frame_dates in dates.items()) + timedelta(days=1)
    for frame_id, frame_dates in dates.items():
        n = k_sets[frame_id]
        if len(frame_dates) >= (n + 1) * k and frame_dates[(n + 1) * k - 1] < data_end_date:
            sys.exit(f"ERROR: frame {frame_id} would walk more than {n} k-sets before {data_end_date:%Y-%m-%d}, "
                     f"where another frame's last k-set ends")

    with open(args.batch_proc) as f:
        batch_proc = json.load(f)
    batch_proc.update(k=k, m=args.m, frames=list(args.frame_ids),
                      data_end_date=data_end_date.strftime("%Y-%m-%dT%H:%M:%S"))
    with open(args.out_batch_proc, "w") as f:
        json.dump(batch_proc, f, indent=4)

    def counts(frame_id, l3, compressed):
        return [{"dataset": "L3_DISP_NI", "metadata.frame_id": frame_id, "count": l3},
                {"dataset": "L2_GSLC_COMPRESSED", "metadata.frame_id": frame_id, "count": compressed}]

    datasets = {"datasets": {f"f{frame_id}_k_set_{i}": counts(frame_id, i * k - 1, i)
                             for frame_id in args.frame_ids for i in range(1, k_sets[frame_id] + 1)}}
    with open(args.out_datasets, "w") as f:
        json.dump(datasets, f, indent=4)

    for frame_id, frame_dates in dates.items():
        print(f"k_sets {frame_id} {k_sets[frame_id]}")
        for i in range(k_sets[frame_id]):
            first, last = frame_dates[i * k], frame_dates[(i + 1) * k - 1]
            m = min(i, args.m - 1) + 1
            print(f"frame {frame_id} k-set {i + 1}: {first:%Y-%m-%d}..{last:%Y-%m-%d} with m={m} "
                  f"({m - 1} compressed GSLCs), {(i + 1) * k - 1} L3_DISP_NI products in total after it")
    print(f"data_end_date {batch_proc['data_end_date']}")


if __name__ == "__main__":
    main()

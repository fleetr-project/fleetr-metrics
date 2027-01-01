# Metrics collection, TSDB, and rollout analysis

Design for fleetr-project/fleetr-metrics#1 (Phase 2, ROADMAP "Metrics
collection + TSDB"). The consumer that shapes everything here is
metrics-driven rollback: `fleetr-metrics` indicators (error rate, p99)
referenced from a Deployment's `rollout.analysis`, rolling back on
threshold breach (fleetr `docs/PLAN.md`). GOAL.md requires verification
with fake metrics and synthetic traffic, and simulator-measured
false-action rates; that is only possible if the core is deterministic.

Status: the sans-IO core, the analysis evaluator, and the versioned
snapshot/restore persistence primitive in `src/lib.rs` are implemented
and tested. Collection, wiring snapshot bytes to durable storage, the
`rollout.analysis` API field, and the rollback controller are child
Issues at the end of this document, not implemented here.

## Sample model

A sample is `(metric name, labels, timestamp_ms, value)`:

- **Series identity** is the metric name plus the full label set,
  canonicalised (sorted, duplicate label names rejected) so producer
  label order never splits one series into two.
- **Labels** are low-cardinality dimensions chosen by the platform
  (`deployment`, `pod`, `node`, `status_class`), never unbounded values
  (request ids, user ids, raw paths). See cardinality below.
- **Timestamps** are milliseconds since the Unix epoch, supplied by the
  caller. The core never reads a clock (sans-IO, RULES.md #2), which is
  what makes fake-metric verification exact.
- **Kinds**: `Counter` (monotonic total, may reset to zero on restart;
  negative values rejected), `Gauge` (up/down value), `Histogram`
  (observations; negative observations rejected, since the first bucket
  interpolates from a 0 lower bound). A series' kind is fixed at creation; a mismatched
  sample is rejected without mutating the store, as are NaN/infinite
  values.
- **p99 without storing observations**: histogram observations are never
  retained raw. `observe` increments one of a fixed set of bucket
  counters (default upper bounds 0.005s..10s plus `+Inf`, configurable),
  aggregated per 60s time bucket. A quantile query sums bucket counts
  over the window and linearly interpolates inside the bucket containing
  the requested rank, assuming observations spread uniformly within a
  bucket. The result is therefore within one bucket width of the true
  quantile — bucket layout is the accuracy/memory knob, and tests pin
  both the bound and the interpolation. If the quantile falls in the
  `+Inf` bucket only the highest finite bound is known, and that lower
  bound is returned (documented, never silently precise).

## Collection

Producers, in the order they should be wired (child Issues):

1. **Agent/node**: CPU, memory, restart counts per Pod; node pressure
   signals that also feed evacuation. The agent already knows Pod
   identity, so labels are trustworthy.
2. **Control plane**: API request totals/errors and latency, controller
   reconcile outcomes — the error-rate and p99 series rollback consumes.
3. **Workloads**: application metrics, later, behind the same ingest
   shape; untrusted label values make the cardinality cap load-bearing.

Transport is **push from agent to server** in batches (the agent already
maintains a connection for Pod sync and leases; a scrape model would need
inbound reachability to every Pod, which Pod networking does not provide
yet). Nominal interval 15s for counters/gauges; histogram observations
are bucketed at the producer or on ingest into the same 60s aggregation.

**Partitions**: samples are timestamped at the producer and buffered
there; on reconnect they are delivered late and out of order. The core
accepts out-of-order points (inserted in timestamp order) and treats a
redelivered timestamp as a replacement, so replay is idempotent and
cannot double-count a counter. Data older than retention on arrival is
dropped by the next compaction. Hypothesis: 15s push with producer
buffering keeps analysis windows (minutes) accurate across the
partitions the simulator injects; verify with the fault-injection
simulator measuring verdict flips versus a no-partition run.

## TSDB storage

The core is in-memory, with a versioned whole-store snapshot as the
persistence primitive, so the same core can be backed by disk without
changing queries:

- **Snapshot/restore**: `Store::snapshot()` encodes every series (key,
  kind, raw and folded points, histogram time buckets) and the rejection
  counters to bytes with a magic + version header and the histogram
  bounds; `Store::restore(config, bytes)` decodes bounds-checked --
  truncated, bad-magic, unknown-version, trailing-byte, and
  oversized-count inputs error, never panic or allocate unboundedly
  (counts are capped by the config limits and the remaining bytes) --
  and enforces the config caps and bounds on the decoded data. The
  caller owns writing the bytes somewhere durable; that wiring is a
  child Issue.
- **Snapshot merge** (fleetr-metrics#9): `Store::merge_snapshot(bytes)`
  absorbs another node's snapshot, the core a cluster-wide aggregation
  tier needs; the transport is integration work. It is atomic (a
  corrupt/truncated/version-mismatched snapshot changes nothing and
  returns the `SnapshotError`), idempotent (identical points and
  histogram time buckets dedupe, so a re-push after a disconnect adds
  nothing; histogram counts and folded gauge aggregates are never
  summed, which would double-count re-pushes), and deterministic on
  conflict: stored data wins -- a different value at a stored
  timestamp, different counts at a stored bucket start, or a kind
  mismatch is skipped and counted, never overwritten, so a counter
  cannot go backwards under a reader. This store's series/label/
  point/bucket caps apply as for ingest, with drops counted in the
  returned `MergeReport`; retention applies at the next `compact`,
  as for ingest. The sender's rejection counters are not merged.
- **Append format** (child Issue, if whole-store snapshots prove too
  coarse): per-series append-only segments of `(timestamp_ms, value)`
  for points and `(bucket_start, counts)` for histograms, written in
  ingest order, compacted by the same retention/downsampling rules. No
  general index: queries are series-key + time window only (see query
  surface).
- **Retention tiers** (defaults, all configurable): raw points 6h,
  downsampled points 7d total retention. `compact(now)` drops points
  older than retention, folds older-than-raw points into 5-minute
  buckets (gauge: bucket sum+count with an explicit folded marker, so
  re-folding a bucket that periodic compaction only partly folded -- or
  that a late point landed in, including a bucket folded from a single
  sample -- still yields the true mean, never a mean of means; a late
  point on a folded bucket's timestamp joins the aggregate rather than
  replacing it, so a true redelivery at exactly the bucket start is the
  one accepted double-count; counter: last point of the
  bucket at its own timestamp, so rate stays meaningful), drops histogram time
  buckets that end before the retention cutoff, and removes series left
  empty.
- **Cardinality limits**: a hard cap on distinct series (default
  10,000) and on labels per series (default 16). A new label combination
  beyond the cap is rejected with `CardinalityLimit`; existing series
  keep ingesting, so a label explosion degrades the exploding producer,
  not the store. Empty-series removal in compaction frees budget, so
  churned Pods do not permanently consume the cap.
- **Per-series entry limits**: a hard cap on stored points in one
  counter/gauge series (`max_points_per_series`, default 10,000) and on
  stored time buckets in one histogram series
  (`max_histogram_time_buckets_per_series`, default 20,000). These bound
  the other explosion axis: one existing series receiving samples at
  unboundedly many distinct timestamps (or histogram observations in
  unboundedly many distinct time buckets), including far-future
  timestamps that retention compaction cannot drop. Only growth is
  capped, mirroring the cardinality cap: at the cap, a sample at a new
  distinct timestamp is rejected with `PointLimit` and an observation
  in a new time bucket with `HistogramTimeBucketLimit`, in both cases
  without mutating the store, while a sample at an already-stored
  timestamp (redelivery replaces the point; a late point joins a folded
  gauge bucket) and an observation in an already-stored time bucket
  still succeed, and other series are unaffected. Compaction dropping
  or folding old entries frees space. The one difference from the
  cardinality cap: a producer that fills its own series' cap with
  far-future timestamps wedges that series for *new* timestamps until
  those entries age into retention, because nothing may evict them
  silently; the damage stays confined to that producer's series. The
  defaults leave headroom over the steady state implied by the
  retention tiers (under 3,500 points at the nominal 15s interval;
  10,080 histogram time buckets for 7d of 60s buckets), so normal
  ingest and delayed compaction do not hit them.
- **Exact bound**: together the caps bound stored entries exactly — at
  most `max_series * max_points_per_series` counter/gauge points and at
  most `max_series * max_histogram_time_buckets_per_series` histogram
  time buckets, each bucket holding `histogram_bounds.len() + 1` counts.
  Sizing that product to the machine's memory is the operator's job;
  the caps guarantee the bound, not a particular byte total.
  Rejections are counted and surfaced — a silent cap would hide exactly
  the misbehaving producer it protects against. Every rejection is
  returned to the caller as an `IngestError` and increments exactly one
  per-reason counter in `Store::rejection_counters()` (one counter per
  `IngestError` variant: cardinality, point and histogram time-bucket
  caps, too many labels, kind mismatch, non-finite or negative values),
  consistently across all cap kinds. The counters only increase, survive
  `compact` and series being dropped, and an accepted sample increments
  none of them. Empty-name and duplicate-label rejections happen in
  `SeriesKey::new`, before a sample reaches the store, so the caller
  reports those through `Store::record_key_rejection` to count them the
  same way. For a transport or series consumer,
  `Store::rejection_counter_samples(timestamp_ms)` (or
  `RejectionCounters::samples`) returns them as ordinary counter
  samples: metric `fleetr_metrics_ingest_rejections_total`, one series
  per reason distinguished by a `reason` label with stable snake_case
  values, in field order, zero counters included so every reason series
  exists before its first rejection. Re-ingesting the same snapshot at
  the same timestamp replaces points instead of double-counting. The
  transport wiring itself is not done here.

## Query surface

Deliberately not a query language. The three questions rollout analysis
and autoscaling actually ask:

- `rate(key, window)` — counter increase per second, correcting resets
  (a value drop means restart-from-zero; the post-reset value is the
  increase since reset). Divided by the first-to-last point span in the
  window; **no extrapolation** to window edges, so sparse data yields a
  shorter effective window rather than an invented one. Fewer than two
  points is `None`, never 0.
- `error_ratio(errors, total, window)` — increase over increase. `None`
  when the total did not move: a ratio over zero requests is undefined,
  never reported as 0 (healthy) or 1 (breach).
- `quantile(key, q, window)` — histogram quantile as described above;
  `None` on an empty window. Window edges are accurate to one histogram
  time bucket (60s), because intersecting time buckets count in full.
- `gauge_mean(key, window)` for autoscaling inputs.

Aggregation across series (e.g. all Pods of a Deployment) is the caller's
job in this slice: producers should emit a Deployment-labelled series for
analysis, rather than the TSDB growing label-matching query semantics.
Revisit if a real consumer needs ad-hoc aggregation (recorded here as
the condition).

## Rollout analysis semantics

An analysis rule is `(threshold, window, min_samples)`; evaluation over
the window ending at `now` returns exactly one of three verdicts:

- **Breach** — measured value strictly above threshold, with at least
  `min_samples` samples (total-request increase for error rate,
  observation count for a quantile).
- **Healthy** — measured value at or below threshold, same sample floor.
- **InsufficientData** — no measurement, fewer than `min_samples`, a
  non-finite threshold (an invalid rule; `value > NaN` is false, so without
  this guard a NaN threshold would declare every rollout healthy), or a
  censored quantile that cannot prove a breach (below).

A quantile in the `+Inf` bucket is censored: only the highest finite
bound is known, as a lower bound on the true quantile. The evaluator
never treats that bound as an exact measurement — it would declare
Healthy against any threshold above the bound, however bad the true
tail. A censored quantile breaches only when the lower bound itself is
strictly above the threshold (then the true quantile certainly is);
otherwise it is insufficient-data, never healthy. Size the histogram
bounds so the analysis threshold sits below the highest finite bound if
a Healthy verdict must be reachable.

The three-way split is the safety property: the controller never rolls
back on no data, and never declares a rollout healthy on no data either
(it waits, or times out by its own policy). A 100% error ratio over 3
requests is insufficient-data, not a breach. Threshold comparison is
strictly-above so "error rate <= 5%" means exactly what the operator
wrote. Consecutive-breach requirements, evaluation cadence, and what
the controller does with each verdict belong to the rollback controller
child Issue; this crate only evaluates one window purely.

Verification per GOAL.md: fake metrics drive `evaluate_error_ratio` /
`evaluate_quantile` deterministically in tests here; the simulator child
Issue measures false-rollback rate under synthetic traffic before the
controller is allowed to act on verdicts.

## Child issues

Proposed, sequenced for the runner. Cross-repo children are listed for
the planner to file in their repos; none are implemented here.

1. **Persist the TSDB** — fleetr-metrics / fleetr. Done in this crate:
   the versioned snapshot/restore primitive above. Remaining: wiring it
   into the agent (write snapshot bytes durably, restore on start), and
   append segments only if snapshots prove too coarse. Depends on: this
   Issue.
2. **Count and surface ingest rejections** — fleetr-metrics. Done:
   per-reason rejection counters (one per `IngestError` variant) on the
   store, readable via `Store::rejection_counters()`, with
   key-construction rejections reported via `record_key_rejection`, so
   cap hits are visible instead of silent, and exposed as counter
   samples (`fleetr_metrics_ingest_rejections_total{reason=...}`, zeros
   included) via `rejection_counter_samples` for transport/series
   consumers. Wiring those samples over a transport remains for a later
   child if a consumer needs it.
3. **Agent metrics collection and push** — fleetr-agent (companion in
   fleetr for wiring). Scope: per-Pod CPU/memory/restart counters and
   gauges, 15s batched push, producer-side buffering across partitions.
   Depends on: 1.
4. **Control-plane request metrics** — fleetr-api. Scope: request
   total/error counters and latency histogram with Deployment labels,
   emitted into the store. Depends on: 1.
5. **`rollout.analysis` field on Deployment** — fleetr-api (schema in
   fleetr-schema). Scope: threshold/window/min-samples rules referencing
   error-rate or p99 indicators, validated at apply time. Depends on: 4.
6. **Metrics-driven rollback controller** — fleetr-ctrl (wiring in
   fleetr). Scope: evaluate rules per rollout, consecutive-breach
   policy, rollback action, insufficient-data timeout policy.
   Depends on: 5.
7. **Simulator false-action measurement** — fleetr-sim. Scope: synthetic
   traffic + fault injection, measure false-rollback and missed-breach
   rates for threshold/window/min-samples choices. Depends on: 6
   (evaluator alone suffices to start).
8. **`ctl` metrics display** — fleetr-ctl (wiring in fleetr). Scope:
   show current error rate / p99 and last verdict per Deployment.
   Depends on: 4.
9. **Autoscaling inputs from gauge means** — fleetr-ctrl. Scope: consume
   `gauge_mean` for scale decisions; separate from rollback. Depends
   on: 3.

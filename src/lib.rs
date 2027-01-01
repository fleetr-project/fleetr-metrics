//! Metrics collection and TSDB for rollout analysis and autoscaling (Phase 2).
//!
//! First slice of fleetr-project/fleetr-metrics#1: the sans-IO TSDB core
//! and the pure rollout-analysis evaluator described in `docs/metrics.md`.
//! No sockets, files, threads, or system clock: every timestamp is
//! supplied by the caller (milliseconds since the Unix epoch), so
//! behaviour is deterministic and unit-testable. The store can encode
//! itself to versioned snapshot bytes ([`Store::snapshot`]) and restore
//! from them ([`Store::restore`]), so series can survive a process
//! restart, and can absorb another node's snapshot
//! ([`Store::merge_snapshot`]) for cluster-wide aggregation; writing
//! those bytes somewhere durable, collection (agent
//! scrape/push), and the rollback controller are child Issues listed in
//! the design doc, not this crate slice.
//!
//! Model summary:
//! - A series is identified by a metric name plus a canonical label set.
//! - Counter and gauge series store `(timestamp_ms, value)` points.
//! - Histogram series never store raw observations: `observe` increments
//!   fixed bucket counters aggregated per time bucket, and quantile queries
//!   interpolate inside a bucket, so the error is bounded by bucket width.
//! - Retention, downsampling, a hard series-cardinality cap, and hard
//!   per-series caps on stored points and histogram time buckets keep the
//!   number of stored entries bounded (see `Config`); a label or timestamp
//!   explosion is rejected instead of growing a series without bound.

use std::collections::BTreeMap;
use std::fmt;

/// Default histogram bucket upper bounds (inclusive), in the observed unit
/// (seconds for latency). The implicit final bucket is `+Inf`.
pub const DEFAULT_HISTOGRAM_BOUNDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// What kind of values a series holds. Fixed when the series is created;
/// ingesting a different kind under the same key is an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Monotonically increasing total; may reset to zero on restart.
    Counter,
    /// A value that can go up and down.
    Gauge,
    /// Bucketed observations, queried by quantile.
    Histogram,
}

/// Identity of a series: metric name plus labels in canonical (sorted,
/// duplicate-free) order, so the same label set always maps to one series
/// regardless of the order the producer emitted it in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey {
    name: String,
    labels: Vec<(String, String)>,
}

impl SeriesKey {
    /// Build a key, canonicalising label order. Rejects an empty metric
    /// name, an empty label name, and duplicate label names.
    pub fn new(
        name: impl Into<String>,
        labels: Vec<(String, String)>,
    ) -> Result<Self, IngestError> {
        let name = name.into();
        if name.is_empty() {
            return Err(IngestError::EmptyName);
        }
        let mut labels = labels;
        labels.sort();
        for pair in labels.windows(2) {
            if pair[0].0 == pair[1].0 {
                return Err(IngestError::DuplicateLabel(pair[0].0.clone()));
            }
        }
        if labels.iter().any(|(k, _)| k.is_empty()) {
            return Err(IngestError::EmptyName);
        }
        Ok(Self { name, labels })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn labels(&self) -> &[(String, String)] {
        &self.labels
    }
}

/// One counter or gauge sample. Histogram observations go through
/// [`Store::observe`] instead, so raw values are never retained.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub key: SeriesKey,
    pub kind: Kind,
    pub timestamp_ms: i64,
    pub value: f64,
}

/// Why a sample or observation was rejected. Rejection never mutates any
/// series, so a bad producer cannot corrupt existing data; the only state
/// it changes is the matching [`RejectionCounters`] counter, so hitting a
/// cap is visible instead of silent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestError {
    EmptyName,
    DuplicateLabel(String),
    TooManyLabels {
        limit: usize,
    },
    NonFiniteValue,
    NegativeCounter,
    /// Histogram observations are durations/sizes and must be >= 0; the
    /// first bucket's interpolation lower bound is 0.
    NegativeObservation,
    /// The series already exists with a different kind.
    KindMismatch {
        existing: Kind,
        got: Kind,
    },
    /// A new series would exceed the cardinality cap. Existing series
    /// keep accepting samples; only new label combinations are refused.
    CardinalityLimit {
        limit: usize,
    },
    /// A sample at a new distinct timestamp would exceed the per-series
    /// point cap. Samples at already-stored timestamps (redelivery, or
    /// joining a folded gauge bucket) still succeed, and other series are
    /// unaffected; compaction dropping or folding old points frees space.
    PointLimit {
        limit: usize,
    },
    /// An observation in a new time bucket would exceed the per-series
    /// histogram time-bucket cap. Observations in already-stored time
    /// buckets still succeed, and other series are unaffected; compaction
    /// dropping old time buckets frees space.
    HistogramTimeBucketLimit {
        limit: usize,
    },
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyName => write!(f, "metric or label name is empty"),
            Self::DuplicateLabel(k) => write!(f, "duplicate label name {k:?}"),
            Self::TooManyLabels { limit } => write!(f, "more than {limit} labels"),
            Self::NonFiniteValue => write!(f, "value is NaN or infinite"),
            Self::NegativeCounter => write!(f, "counter value is negative"),
            Self::NegativeObservation => write!(f, "histogram observation is negative"),
            Self::KindMismatch { existing, got } => {
                write!(f, "series kind is {existing:?}, sample is {got:?}")
            }
            Self::CardinalityLimit { limit } => {
                write!(f, "series cardinality cap of {limit} reached")
            }
            Self::PointLimit { limit } => {
                write!(f, "per-series point cap of {limit} reached")
            }
            Self::HistogramTimeBucketLimit { limit } => {
                write!(f, "per-series histogram time-bucket cap of {limit} reached")
            }
        }
    }
}

impl std::error::Error for IngestError {}

/// How many samples or observations have been rejected, by reason: one
/// counter per [`IngestError`] variant, so a new variant cannot be added
/// without deciding which counter it increments (the recording match is
/// exhaustive). Counters only ever increase, are never reset by
/// [`Store::compact`], and survive series being dropped, so a producer
/// that keeps hitting a cap stays visible after its series churn away.
/// Read them with [`Store::rejection_counters`], or as ordinary counter
/// samples with [`RejectionCounters::samples`] /
/// [`Store::rejection_counter_samples`] for a transport or another
/// store; the transport wiring itself is out of scope here.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RejectionCounters {
    pub empty_name: u64,
    pub duplicate_label: u64,
    pub too_many_labels: u64,
    pub non_finite_value: u64,
    pub negative_counter: u64,
    pub negative_observation: u64,
    pub kind_mismatch: u64,
    pub cardinality_limit: u64,
    pub point_limit: u64,
    pub histogram_time_bucket_limit: u64,
}

/// Metric name of the counter samples [`RejectionCounters::samples`]
/// produces, one series per rejection reason, distinguished by the
/// `reason` label.
pub const REJECTION_COUNTERS_METRIC: &str = "fleetr_metrics_ingest_rejections_total";

impl RejectionCounters {
    /// These counters as ordinary counter samples at `timestamp_ms`, for
    /// a transport or series consumer that only speaks [`Sample`]s.
    ///
    /// One sample per [`IngestError`] variant, always all ten — zero
    /// counters are included, so a consumer sees every reason series
    /// exist (and can compute a zero rate) instead of a series appearing
    /// only after its first rejection. Order is deterministic: the
    /// field order of this struct. Every sample has kind
    /// [`Kind::Counter`], name [`REJECTION_COUNTERS_METRIC`], and a
    /// single `reason` label whose value is the stable snake_case field
    /// name (`empty_name`, `duplicate_label`, `too_many_labels`,
    /// `non_finite_value`, `negative_counter`, `negative_observation`,
    /// `kind_mismatch`, `cardinality_limit`, `point_limit`,
    /// `histogram_time_bucket_limit`), so the samples ingest into a
    /// default-config [`Store`] without rejection. Values are the
    /// cumulative counts as `f64`, so a count above 2^53 would lose
    /// integer precision, as with any counter sample.
    ///
    /// Ingesting the same snapshot twice at the same timestamp does not
    /// double-count: counter redelivery at an already-stored timestamp
    /// replaces that point (see [`Store::ingest`]).
    pub fn samples(&self, timestamp_ms: i64) -> Vec<Sample> {
        [
            ("empty_name", self.empty_name),
            ("duplicate_label", self.duplicate_label),
            ("too_many_labels", self.too_many_labels),
            ("non_finite_value", self.non_finite_value),
            ("negative_counter", self.negative_counter),
            ("negative_observation", self.negative_observation),
            ("kind_mismatch", self.kind_mismatch),
            ("cardinality_limit", self.cardinality_limit),
            ("point_limit", self.point_limit),
            (
                "histogram_time_bucket_limit",
                self.histogram_time_bucket_limit,
            ),
        ]
        .into_iter()
        .map(|(reason, count)| Sample {
            // The name and the single label are non-empty constants, so
            // key construction cannot fail here.
            key: SeriesKey::new(
                REJECTION_COUNTERS_METRIC,
                vec![("reason".to_string(), reason.to_string())],
            )
            .expect("constant metric name and label are valid"),
            kind: Kind::Counter,
            timestamp_ms,
            value: count as f64,
        })
        .collect()
    }

    /// Total rejections across every reason. Saturates at `u64::MAX`,
    /// matching `record`: the fields are public, so a caller can
    /// construct counters whose plain sum would overflow even though a
    /// store cannot reach that state.
    pub fn total(&self) -> u64 {
        [
            self.empty_name,
            self.duplicate_label,
            self.too_many_labels,
            self.non_finite_value,
            self.negative_counter,
            self.negative_observation,
            self.kind_mismatch,
            self.cardinality_limit,
            self.point_limit,
            self.histogram_time_bucket_limit,
        ]
        .into_iter()
        .fold(0u64, u64::saturating_add)
    }

    fn record(&mut self, error: &IngestError) {
        let counter = match error {
            IngestError::EmptyName => &mut self.empty_name,
            IngestError::DuplicateLabel(_) => &mut self.duplicate_label,
            IngestError::TooManyLabels { .. } => &mut self.too_many_labels,
            IngestError::NonFiniteValue => &mut self.non_finite_value,
            IngestError::NegativeCounter => &mut self.negative_counter,
            IngestError::NegativeObservation => &mut self.negative_observation,
            IngestError::KindMismatch { .. } => &mut self.kind_mismatch,
            IngestError::CardinalityLimit { .. } => &mut self.cardinality_limit,
            IngestError::PointLimit { .. } => &mut self.point_limit,
            IngestError::HistogramTimeBucketLimit { .. } => &mut self.histogram_time_bucket_limit,
        };
        *counter = counter.saturating_add(1);
    }
}

/// Bounds that keep the store's memory finite. All durations are
/// milliseconds; timestamps are caller-supplied.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// Points and histogram time buckets older than `now - retention_ms`
    /// are dropped by [`Store::compact`].
    pub retention_ms: i64,
    /// Points older than `now - raw_retention_ms` (but inside retention)
    /// are downsampled into `downsample_bucket_ms` buckets by compact.
    pub raw_retention_ms: i64,
    pub downsample_bucket_ms: i64,
    /// Hard cap on distinct series (name + label set combinations).
    pub max_series: usize,
    /// Hard cap on labels per series.
    pub max_labels: usize,
    /// Hard cap on stored points in one counter/gauge series. This is
    /// what bounds a single series against a producer sending samples at
    /// unboundedly many distinct timestamps (including far-future ones
    /// retention compaction cannot drop): once the cap is reached, a
    /// sample at a new timestamp is rejected with
    /// [`IngestError::PointLimit`], while a sample at an already-stored
    /// timestamp still replaces/joins that point. The default leaves
    /// headroom over the steady state implied by the other defaults
    /// (6h raw at the nominal 15s interval plus 7d of 5-minute
    /// downsampled buckets is under 3,500 points).
    pub max_points_per_series: usize,
    /// Hard cap on stored time buckets in one histogram series, the
    /// histogram counterpart of `max_points_per_series`: an observation
    /// in a new time bucket beyond the cap is rejected with
    /// [`IngestError::HistogramTimeBucketLimit`], while observations in
    /// already-stored time buckets still count. The default is about
    /// twice the steady state implied by the other defaults (7d of
    /// 60-second buckets is 10,080), leaving room for delayed compaction.
    ///
    /// Together with `max_series` these caps bound the store's stored
    /// entries exactly: at most `max_series * max_points_per_series`
    /// counter/gauge points and at most
    /// `max_series * max_histogram_time_buckets_per_series` histogram
    /// time buckets (each holding `histogram_bounds.len() + 1` counts).
    /// Sizing that product to the machine's memory is the operator's
    /// job; the caps guarantee the bound, not a particular byte total.
    pub max_histogram_time_buckets_per_series: usize,
    /// Histogram bucket upper bounds, strictly increasing and finite.
    pub histogram_bounds: Vec<f64>,
    /// Width of the time buckets histogram counts are aggregated into.
    pub histogram_bucket_ms: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            retention_ms: 7 * 24 * 60 * 60 * 1000,
            raw_retention_ms: 6 * 60 * 60 * 1000,
            downsample_bucket_ms: 5 * 60 * 1000,
            max_series: 10_000,
            max_labels: 16,
            max_points_per_series: 10_000,
            max_histogram_time_buckets_per_series: 20_000,
            histogram_bounds: DEFAULT_HISTOGRAM_BOUNDS.to_vec(),
            histogram_bucket_ms: 60 * 1000,
        }
    }
}

/// One stored counter/gauge point. Raw points have `folded == false`,
/// `weight == 1`, and `value` is the sample. A downsampled gauge bucket
/// has `folded == true`, keeps `value` as the *sum* of its samples and
/// `weight` as their count, so re-folding it together with later raw
/// points (periodic compaction sweeping across a bucket, or a late
/// out-of-order point landing in a folded bucket) still yields the true
/// mean instead of an unweighted mean of means. `folded` is explicit
/// rather than inferred from `weight > 1`: a bucket folded from exactly
/// one sample has weight 1 but is still an aggregate, and a late point
/// landing on its timestamp must join it, not replace it. Counter points
/// are never folded aggregates (compaction keeps the bucket's last raw
/// point), so they always have `folded == false`, weight 1, and `value`
/// is the counter reading.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Point {
    timestamp_ms: i64,
    value: f64,
    weight: u64,
    folded: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum SeriesData {
    Points {
        kind: Kind, // Counter or Gauge
        /// Sorted by timestamp; at most one point per timestamp.
        points: Vec<Point>,
    },
    Histogram {
        /// bucket_start_ms -> counts per bound, plus a final +Inf count.
        buckets: BTreeMap<i64, Vec<u64>>,
    },
}

impl SeriesData {
    fn kind(&self) -> Kind {
        match self {
            Self::Points { kind, .. } => *kind,
            Self::Histogram { .. } => Kind::Histogram,
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Points { points, .. } => points.is_empty(),
            Self::Histogram { buckets } => buckets.is_empty(),
        }
    }
}

/// What one [`Store::compact`] call removed or folded, for observability
/// and tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CompactReport {
    pub points_dropped: usize,
    pub points_downsampled: usize,
    pub histogram_buckets_dropped: usize,
    pub series_dropped: usize,
}

/// The TSDB core. Sans-IO: callers feed samples in and run
/// queries; nothing here reads a clock or touches the network or disk.
#[derive(Debug, Clone)]
pub struct Store {
    config: Config,
    series: BTreeMap<SeriesKey, SeriesData>,
    rejections: RejectionCounters,
}

/// The config rules [`Store::new`] enforces by panicking, shared with
/// [`Store::restore`], which reports them as an error instead: a store
/// must never exist under a config that later operations divide by or
/// index into (e.g. `histogram_bucket_ms: 0` panics in `observe`).
fn validate_config(config: &Config) -> Result<(), &'static str> {
    if config.retention_ms <= 0 {
        return Err("retention_ms must be positive");
    }
    if config.raw_retention_ms <= 0 || config.raw_retention_ms > config.retention_ms {
        return Err("raw_retention_ms must be in (0, retention_ms]");
    }
    if config.downsample_bucket_ms <= 0 {
        return Err("downsample_bucket_ms must be positive");
    }
    if config.histogram_bucket_ms <= 0 {
        return Err("histogram_bucket_ms must be positive");
    }
    if config.max_series == 0 {
        return Err("max_series must be positive");
    }
    if config.max_points_per_series == 0 {
        return Err("max_points_per_series must be positive");
    }
    if config.max_histogram_time_buckets_per_series == 0 {
        return Err("max_histogram_time_buckets_per_series must be positive");
    }
    if config.histogram_bounds.is_empty() {
        return Err("histogram bounds must not be empty");
    }
    if !config.histogram_bounds.iter().all(|b| b.is_finite())
        || !config.histogram_bounds.windows(2).all(|w| w[0] < w[1])
    {
        return Err("histogram bounds must be finite and strictly increasing");
    }
    if config.histogram_bounds[0] <= 0.0 {
        return Err(
            "first histogram bound must be positive: observations are >= 0 \
             and the first bucket interpolates from 0",
        );
    }
    Ok(())
}

impl Store {
    /// Panics on a nonsensical config (non-positive durations, empty or
    /// non-increasing histogram bounds): that is a programming error at
    /// startup, not data to recover from at ingest time.
    pub fn new(config: Config) -> Self {
        if let Err(message) = validate_config(&config) {
            panic!("{message}");
        }
        Self {
            config,
            series: BTreeMap::new(),
            rejections: RejectionCounters::default(),
        }
    }

    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    /// Rejection counters by reason, accumulated over this store's whole
    /// life. Every sample or observation [`Store::ingest`] or
    /// [`Store::observe`] rejects increments exactly the counter for its
    /// [`IngestError`] variant; an accepted sample increments nothing.
    /// Key-construction rejections ([`IngestError::EmptyName`],
    /// [`IngestError::DuplicateLabel`]) happen before a sample reaches
    /// the store, so they are counted only when the caller reports them
    /// through [`Store::record_key_rejection`].
    pub fn rejection_counters(&self) -> RejectionCounters {
        self.rejections
    }

    /// This store's rejection counters as counter samples at
    /// `timestamp_ms`; see [`RejectionCounters::samples`] for the metric
    /// name, `reason` label values, order, and the zero-inclusion rule.
    pub fn rejection_counter_samples(&self, timestamp_ms: i64) -> Vec<Sample> {
        self.rejections.samples(timestamp_ms)
    }

    /// Count a [`SeriesKey::new`] rejection against this store. That
    /// constructor runs before ingest, so the store cannot see the
    /// failure on its own; the caller that tried to build the key for a
    /// sample destined for this store reports it here, keeping
    /// empty-name and duplicate-label rejections as visible as cap hits.
    /// Only `EmptyName` and `DuplicateLabel` are recorded: every other
    /// variant is already counted by `ingest`/`observe` when they return
    /// it, so passing one of those here is a no-op rather than a
    /// double count.
    pub fn record_key_rejection(&mut self, error: &IngestError) {
        if matches!(
            error,
            IngestError::EmptyName | IngestError::DuplicateLabel(_)
        ) {
            self.rejections.record(error);
        }
    }

    /// Ingest one counter or gauge sample. Out-of-order samples are
    /// inserted in timestamp order; a sample whose timestamp already
    /// exists replaces that point, so redelivery after a partition is
    /// idempotent instead of double-counting.
    pub fn ingest(&mut self, sample: Sample) -> Result<(), IngestError> {
        let result = self.ingest_inner(sample);
        if let Err(error) = &result {
            self.rejections.record(error);
        }
        result
    }

    fn ingest_inner(&mut self, sample: Sample) -> Result<(), IngestError> {
        if sample.kind == Kind::Histogram {
            return Err(IngestError::KindMismatch {
                existing: Kind::Histogram,
                got: sample.kind,
            });
        }
        if !sample.value.is_finite() {
            return Err(IngestError::NonFiniteValue);
        }
        if sample.kind == Kind::Counter && sample.value < 0.0 {
            return Err(IngestError::NegativeCounter);
        }
        self.check_labels(&sample.key)?;
        let limit = self.config.max_points_per_series;
        let data = self.series_entry(sample.key, sample.kind)?;
        match data {
            SeriesData::Points { points, .. } => {
                match points.binary_search_by_key(&sample.timestamp_ms, |p| p.timestamp_ms) {
                    // Redelivery of a raw point replaces it (idempotent).
                    // A point landing exactly on a folded gauge bucket
                    // cannot be a redelivery of one retained sample --
                    // the originals are gone -- so it is folded into the
                    // bucket aggregate as one more sample. This holds
                    // even when the bucket was folded from a single
                    // sample (weight 1): `folded`, not the weight, is
                    // what distinguishes an aggregate from a raw point.
                    // Trade-off, accepted uniformly: a true redelivery
                    // of a sample whose timestamp equals the bucket
                    // start joins the aggregate instead of replacing.
                    Ok(i) if points[i].folded => {
                        points[i].value += sample.value;
                        points[i].weight = points[i].weight.saturating_add(1);
                    }
                    Ok(i) => points[i].value = sample.value,
                    // Only growth is capped: a new distinct timestamp
                    // beyond the cap is rejected without mutating, so
                    // distinct-timestamp (including far-future) samples
                    // cannot grow one series without bound.
                    Err(_) if points.len() >= limit => {
                        return Err(IngestError::PointLimit { limit });
                    }
                    Err(i) => points.insert(
                        i,
                        Point {
                            timestamp_ms: sample.timestamp_ms,
                            value: sample.value,
                            weight: 1,
                            folded: false,
                        },
                    ),
                }
                Ok(())
            }
            SeriesData::Histogram { .. } => unreachable!("kind checked in series_entry"),
        }
    }

    /// Record one histogram observation without retaining the raw value:
    /// only the count of its value bucket, aggregated into a time bucket,
    /// is kept. That is what makes p99 answerable at bounded memory.
    pub fn observe(
        &mut self,
        key: SeriesKey,
        timestamp_ms: i64,
        value: f64,
    ) -> Result<(), IngestError> {
        let result = self.observe_inner(key, timestamp_ms, value);
        if let Err(error) = &result {
            self.rejections.record(error);
        }
        result
    }

    fn observe_inner(
        &mut self,
        key: SeriesKey,
        timestamp_ms: i64,
        value: f64,
    ) -> Result<(), IngestError> {
        if !value.is_finite() {
            return Err(IngestError::NonFiniteValue);
        }
        if value < 0.0 {
            return Err(IngestError::NegativeObservation);
        }
        self.check_labels(&key)?;
        let width = self.config.histogram_bucket_ms;
        let n_buckets = self.config.histogram_bounds.len() + 1;
        let idx = self
            .config
            .histogram_bounds
            .iter()
            .position(|&bound| value <= bound)
            .unwrap_or(n_buckets - 1);
        // Saturating: a timestamp near i64::MIN would otherwise make
        // the bucket start underflow; such extreme timestamps share the
        // saturated first bucket instead of panicking.
        let bucket_start = timestamp_ms.div_euclid(width).saturating_mul(width);
        let limit = self.config.max_histogram_time_buckets_per_series;
        let data = self.series_entry(key, Kind::Histogram)?;
        match data {
            SeriesData::Histogram { buckets } => {
                // Only growth is capped, as for points: a new time
                // bucket beyond the cap is rejected without mutating.
                if !buckets.contains_key(&bucket_start) && buckets.len() >= limit {
                    return Err(IngestError::HistogramTimeBucketLimit { limit });
                }
                let counts = buckets
                    .entry(bucket_start)
                    .or_insert_with(|| vec![0; n_buckets]);
                counts[idx] = counts[idx].saturating_add(1);
                Ok(())
            }
            SeriesData::Points { .. } => unreachable!("kind checked in series_entry"),
        }
    }

    fn check_labels(&self, key: &SeriesKey) -> Result<(), IngestError> {
        if key.labels.len() > self.config.max_labels {
            return Err(IngestError::TooManyLabels {
                limit: self.config.max_labels,
            });
        }
        Ok(())
    }

    /// Existing series of the same kind, or a fresh one if the cardinality
    /// cap allows. The cap is checked only for new series.
    fn series_entry(&mut self, key: SeriesKey, kind: Kind) -> Result<&mut SeriesData, IngestError> {
        if let Some(existing) = self.series.get(&key) {
            if existing.kind() != kind {
                return Err(IngestError::KindMismatch {
                    existing: existing.kind(),
                    got: kind,
                });
            }
        } else if self.series.len() >= self.config.max_series {
            return Err(IngestError::CardinalityLimit {
                limit: self.config.max_series,
            });
        }
        Ok(self.series.entry(key).or_insert_with(|| match kind {
            Kind::Histogram => SeriesData::Histogram {
                buckets: BTreeMap::new(),
            },
            kind => SeriesData::Points {
                kind,
                points: Vec::new(),
            },
        }))
    }

    /// Drop data older than retention and downsample data older than the
    /// raw window, relative to caller-supplied `now_ms`. Series left empty
    /// are removed, which frees cardinality budget for new label sets.
    /// Gauges downsample to the bucket mean; counters keep the last point
    /// of each bucket (at its own timestamp) so rate stays meaningful.
    pub fn compact(&mut self, now_ms: i64) -> CompactReport {
        // Saturating: extreme caller-supplied `now_ms` values (or stored
        // far-future/far-past timestamps) must not overflow.
        let retention_cutoff = now_ms.saturating_sub(self.config.retention_ms);
        let raw_cutoff = now_ms.saturating_sub(self.config.raw_retention_ms);
        let width = self.config.downsample_bucket_ms;
        let mut report = CompactReport::default();
        for data in self.series.values_mut() {
            match data {
                SeriesData::Points { kind, points } => {
                    let before = points.len();
                    points.retain(|p| p.timestamp_ms >= retention_cutoff);
                    report.points_dropped += before - points.len();

                    let split = points.partition_point(|p| p.timestamp_ms < raw_cutoff);
                    if split > 1 {
                        let old: Vec<Point> = points.drain(..split).collect();
                        let mut folded: Vec<Point> = Vec::new();
                        let mut i = 0;
                        while i < old.len() {
                            let bucket = old[i].timestamp_ms.div_euclid(width);
                            let mut j = i;
                            let mut sum = 0.0;
                            let mut weight = 0u64;
                            while j < old.len() && old[j].timestamp_ms.div_euclid(width) == bucket {
                                sum += old[j].value;
                                weight = weight.saturating_add(old[j].weight);
                                j += 1;
                            }
                            let point = match kind {
                                // Keep sum+count, not the mean: a later
                                // compaction may re-fold this bucket with
                                // raw points that were still inside the
                                // raw window this time.
                                Kind::Gauge => Point {
                                    // Saturating: near i64::MIN the true
                                    // bucket start lies below i64::MIN.
                                    timestamp_ms: bucket.saturating_mul(width),
                                    value: sum,
                                    weight,
                                    folded: true,
                                },
                                // Counter (Histogram never reaches here):
                                // last value in the bucket, own timestamp.
                                _ => old[j - 1],
                            };
                            folded.push(point);
                            i = j;
                        }
                        report.points_downsampled += old.len() - folded.len();
                        folded.extend_from_slice(points);
                        *points = folded;
                    }
                }
                SeriesData::Histogram { buckets } => {
                    let before = buckets.len();
                    // A time bucket is dropped once it ends before the
                    // retention cutoff, so partially-live buckets survive.
                    buckets.retain(|start, _| {
                        start.saturating_add(self.config.histogram_bucket_ms) > retention_cutoff
                    });
                    report.histogram_buckets_dropped += before - buckets.len();
                }
            }
        }
        let before = self.series.len();
        self.series.retain(|_, data| !data.is_empty());
        report.series_dropped = before - self.series.len();
        report
    }

    fn points_in<'a>(
        &'a self,
        key: &SeriesKey,
        start_ms: i64,
        end_ms: i64,
    ) -> Option<(Kind, impl Iterator<Item = Point> + 'a)> {
        match self.series.get(key)? {
            SeriesData::Points { kind, points } => Some((
                *kind,
                points
                    .iter()
                    .copied()
                    .filter(move |p| p.timestamp_ms >= start_ms && p.timestamp_ms <= end_ms),
            )),
            SeriesData::Histogram { .. } => None,
        }
    }

    /// Total counter increase over `[start_ms, end_ms]`, correcting for
    /// resets: when the value drops, the counter is assumed to have
    /// restarted from zero, so the post-reset value itself is the increase
    /// since the reset. `None` if the series is missing, not a counter, or
    /// has fewer than two points in the window (no basis for an increase).
    pub fn increase(&self, key: &SeriesKey, start_ms: i64, end_ms: i64) -> Option<f64> {
        let (kind, points) = self.points_in(key, start_ms, end_ms)?;
        if kind != Kind::Counter {
            return None;
        }
        let points: Vec<Point> = points.collect();
        if points.len() < 2 {
            return None;
        }
        let mut total = 0.0;
        for pair in points.windows(2) {
            let (prev, cur) = (pair[0].value, pair[1].value);
            total += if cur >= prev { cur - prev } else { cur };
        }
        Some(total)
    }

    /// Counter rate per second over the window: [`Store::increase`] divided
    /// by the span between the first and last point in the window. No
    /// extrapolation to the window edges (documented in docs/metrics.md);
    /// `None` under the same conditions as `increase`.
    pub fn rate(&self, key: &SeriesKey, start_ms: i64, end_ms: i64) -> Option<f64> {
        let increase = self.increase(key, start_ms, end_ms)?;
        let (_, points) = self.points_in(key, start_ms, end_ms)?;
        let points: Vec<Point> = points.collect();
        // Widen before subtracting: the span of an i64::MIN..=i64::MAX
        // counter does not fit in i64.
        let span_ms = points.last()?.timestamp_ms as i128 - points.first()?.timestamp_ms as i128;
        if span_ms <= 0 {
            return None;
        }
        Some(increase / (span_ms as f64 / 1000.0))
    }

    /// `increase(errors) / increase(total)` over the window. `None` when
    /// either increase is unknown or the total did not move: a ratio over
    /// zero requests is undefined, never reported as 0 or 1.
    pub fn error_ratio(
        &self,
        errors: &SeriesKey,
        total: &SeriesKey,
        start_ms: i64,
        end_ms: i64,
    ) -> Option<f64> {
        let total_increase = self.increase(total, start_ms, end_ms)?;
        if total_increase <= 0.0 {
            return None;
        }
        let error_increase = self.increase(errors, start_ms, end_ms)?;
        Some(error_increase / total_increase)
    }

    /// Mean of gauge points in the window, or `None` if there are none.
    pub fn gauge_mean(&self, key: &SeriesKey, start_ms: i64, end_ms: i64) -> Option<f64> {
        let (kind, points) = self.points_in(key, start_ms, end_ms)?;
        if kind != Kind::Gauge {
            return None;
        }
        // Folded gauge buckets store sum+weight, raw points value+1, so
        // this is the mean over original samples, not over stored points.
        let (sum, n) = points.fold((0.0, 0u64), |(s, n), p| {
            (s + p.value, n.saturating_add(p.weight))
        });
        if n == 0 {
            None
        } else {
            Some(sum / n as f64)
        }
    }

    /// Summed histogram bucket counts over time buckets intersecting the
    /// window, plus the total observation count. A time bucket counts in
    /// full if it intersects `[start_ms, end_ms]`; windows are therefore
    /// accurate to one histogram time bucket at each edge.
    fn histogram_counts(
        &self,
        key: &SeriesKey,
        start_ms: i64,
        end_ms: i64,
    ) -> Option<(Vec<u64>, u64)> {
        let buckets = match self.series.get(key)? {
            SeriesData::Histogram { buckets } => buckets,
            SeriesData::Points { .. } => return None,
        };
        let width = self.config.histogram_bucket_ms;
        let mut sums = vec![0u64; self.config.histogram_bounds.len() + 1];
        for (start, counts) in buckets {
            if *start <= end_ms && start.saturating_add(width) > start_ms {
                for (sum, count) in sums.iter_mut().zip(counts) {
                    *sum = sum.saturating_add(*count);
                }
            }
        }
        let total = sums
            .iter()
            .fold(0u64, |total, count| total.saturating_add(*count));
        Some((sums, total))
    }

    /// Number of histogram observations in the window (0 if unknown).
    pub fn observation_count(&self, key: &SeriesKey, start_ms: i64, end_ms: i64) -> u64 {
        self.histogram_counts(key, start_ms, end_ms)
            .map(|(_, total)| total)
            .unwrap_or(0)
    }

    /// Quantile `q` in `[0, 1]` of a histogram over the window, by linear
    /// interpolation inside the bucket containing the `q`-th observation
    /// (assuming observations spread uniformly within a bucket). The
    /// result is therefore within one bucket width of the true quantile.
    /// If the quantile falls in the `+Inf` bucket, the highest finite
    /// bound is returned as a lower bound (censored: the true quantile
    /// is above it, by an unknown amount). Callers that must not treat
    /// a lower bound as an exact measurement -- the analysis evaluator
    /// -- go through `quantile_estimate`, which reports the censoring.
    /// `None` for an empty window, a non-histogram series, or `q`
    /// outside `[0, 1]`.
    pub fn quantile(&self, key: &SeriesKey, q: f64, start_ms: i64, end_ms: i64) -> Option<f64> {
        self.quantile_estimate(key, q, start_ms, end_ms)
            .map(|(value, _censored)| value)
    }

    /// [`Store::quantile`] plus whether the value is censored: `true`
    /// when the quantile fell in the `+Inf` bucket and the value is
    /// only a lower bound on the true quantile.
    fn quantile_estimate(
        &self,
        key: &SeriesKey,
        q: f64,
        start_ms: i64,
        end_ms: i64,
    ) -> Option<(f64, bool)> {
        if !(0.0..=1.0).contains(&q) {
            return None;
        }
        let (counts, total) = self.histogram_counts(key, start_ms, end_ms)?;
        if total == 0 {
            return None;
        }
        let rank = q * total as f64;
        let bounds = &self.config.histogram_bounds;
        let mut cumulative = 0u64;
        for (i, count) in counts.iter().enumerate() {
            let before = cumulative;
            cumulative = cumulative.saturating_add(*count);
            if (cumulative as f64) >= rank && *count > 0 {
                if i >= bounds.len() {
                    // +Inf bucket: only a lower bound is known.
                    return bounds.last().copied().map(|bound| (bound, true));
                }
                let upper = bounds[i];
                let lower = if i == 0 { 0.0 } else { bounds[i - 1] };
                let fraction = (rank - before as f64) / *count as f64;
                return Some((lower + fraction.clamp(0.0, 1.0) * (upper - lower), false));
            }
        }
        bounds.last().copied().map(|bound| (bound, true))
    }
}

/// Snapshot format magic and version. Layout (all integers little-endian,
/// floats as their `f64` bit patterns):
/// magic (4 bytes) | version (u8) | histogram bound count (u64) + bounds |
/// 10 rejection counters (u64 each, field order of [`RejectionCounters`]) |
/// series count (u64) | per series: name, label count + label pairs,
/// kind (u8), then points (count, then timestamp/value/weight/folded per
/// point) or histogram time buckets (count, then bucket start + one count
/// per bound plus the `+Inf` count). Strings are a u64 length + UTF-8.
const SNAPSHOT_MAGIC: &[u8; 4] = b"FLTM";
const SNAPSHOT_VERSION: u8 = 1;

/// Why [`Store::restore`] rejected a snapshot. Decoding is bounds-checked:
/// every count is capped by the corresponding [`Config`] limit and by the
/// bytes actually remaining before anything is allocated for it, so a
/// truncated or hostile input errors instead of panicking or allocating
/// unboundedly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotError {
    BadMagic,
    UnsupportedVersion(u8),
    /// Input ended before a complete snapshot was read.
    Truncated,
    /// Extra bytes after a complete snapshot.
    TrailingBytes,
    /// A count or length exceeds the config cap for it, or the bytes
    /// remaining in the input.
    TooLarge(&'static str),
    /// The snapshot's histogram bounds differ from the config's, so its
    /// bucket counts would not mean the same thing under this config.
    BoundsMismatch,
    /// Structurally complete but violates a store invariant (duplicate
    /// series, non-increasing timestamps, bad kind byte, ...).
    Invalid(&'static str),
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadMagic => write!(f, "not a fleetr-metrics snapshot (bad magic)"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported snapshot version {v}"),
            Self::Truncated => write!(f, "snapshot is truncated"),
            Self::TrailingBytes => write!(f, "trailing bytes after snapshot"),
            Self::TooLarge(what) => write!(f, "snapshot {what} exceeds its limit"),
            Self::BoundsMismatch => {
                write!(f, "snapshot histogram bounds differ from the config")
            }
            Self::Invalid(what) => write!(f, "invalid snapshot: {what}"),
        }
    }
}

impl std::error::Error for SnapshotError {}

fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_str(out: &mut Vec<u8>, value: &str) {
    push_u64(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

struct SnapshotReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> SnapshotReader<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], SnapshotError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&end| end <= self.bytes.len())
            .ok_or(SnapshotError::Truncated)?;
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, SnapshotError> {
        Ok(self.take(1)?[0])
    }

    fn u64(&mut self) -> Result<u64, SnapshotError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64, SnapshotError> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn f64(&mut self) -> Result<f64, SnapshotError> {
        Ok(f64::from_bits(self.u64()?))
    }

    /// A count that must fit both the config `limit` and the input: each
    /// entry needs at least `min_entry_bytes`, so a larger count cannot
    /// be present in the remaining bytes. Checked before allocating.
    fn count(
        &mut self,
        limit: usize,
        min_entry_bytes: usize,
        what: &'static str,
    ) -> Result<usize, SnapshotError> {
        let raw = self.u64()?;
        let count = usize::try_from(raw).map_err(|_| SnapshotError::TooLarge(what))?;
        if count > limit || count > self.remaining() / min_entry_bytes.max(1) {
            return Err(SnapshotError::TooLarge(what));
        }
        Ok(count)
    }

    fn string(&mut self, what: &'static str) -> Result<String, SnapshotError> {
        let len = self.count(usize::MAX, 1, what)?;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| SnapshotError::Invalid("non-UTF-8 string"))
    }
}

impl Store {
    /// Encode the whole store -- every series (key, kind, raw and folded
    /// points, histogram buckets) and the rejection counters -- as
    /// versioned bytes (see the layout above [`SnapshotError`]). This is
    /// the persistence primitive: the caller owns writing the bytes
    /// somewhere durable and handing them back to [`Store::restore`] on
    /// restart, so series survive an agent restart. Sans-IO, like the
    /// rest of the crate: no file or clock access here.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.push(SNAPSHOT_VERSION);
        push_u64(&mut out, self.config.histogram_bounds.len() as u64);
        for bound in &self.config.histogram_bounds {
            push_u64(&mut out, bound.to_bits());
        }
        let r = &self.rejections;
        for counter in [
            r.empty_name,
            r.duplicate_label,
            r.too_many_labels,
            r.non_finite_value,
            r.negative_counter,
            r.negative_observation,
            r.kind_mismatch,
            r.cardinality_limit,
            r.point_limit,
            r.histogram_time_bucket_limit,
        ] {
            push_u64(&mut out, counter);
        }
        push_u64(&mut out, self.series.len() as u64);
        for (key, data) in &self.series {
            push_str(&mut out, &key.name);
            push_u64(&mut out, key.labels.len() as u64);
            for (name, value) in &key.labels {
                push_str(&mut out, name);
                push_str(&mut out, value);
            }
            match data {
                SeriesData::Points { kind, points } => {
                    out.push(match kind {
                        Kind::Counter => 0,
                        Kind::Gauge => 1,
                        Kind::Histogram => unreachable!("histogram is its own variant"),
                    });
                    push_u64(&mut out, points.len() as u64);
                    for point in points {
                        out.extend_from_slice(&point.timestamp_ms.to_le_bytes());
                        push_u64(&mut out, point.value.to_bits());
                        push_u64(&mut out, point.weight);
                        out.push(point.folded as u8);
                    }
                }
                SeriesData::Histogram { buckets } => {
                    out.push(2);
                    push_u64(&mut out, buckets.len() as u64);
                    for (start, counts) in buckets {
                        out.extend_from_slice(&start.to_le_bytes());
                        for count in counts {
                            push_u64(&mut out, *count);
                        }
                    }
                }
            }
        }
        out
    }

    /// Decode a snapshot taken by [`Store::snapshot`] into a store under
    /// `config`. The config's caps are enforced on the decoded data
    /// (series, labels, points, histogram time buckets), and its
    /// histogram bounds must match the snapshot's exactly, since bucket
    /// counts are meaningless under different bounds; other config fields
    /// (retention, bucket widths) may differ and simply govern future
    /// ingest/compaction. Store invariants ingest maintains -- canonical
    /// keys, strictly increasing point timestamps, counter points unfolded with weight 1 and finite
    /// non-negative values, raw gauge points finite with weight 1 -- are
    /// re-checked, so a corrupt snapshot cannot smuggle in a state the
    /// store itself could never reach. (A folded gauge sum may be
    /// infinite, from folding finite samples whose sum overflowed; that
    /// state is reachable, so it round-trips.) The config itself is
    /// validated with the same rules [`Store::new`] panics on, reported
    /// as [`SnapshotError::Invalid`] here, so restore never returns a
    /// store whose config makes a later operation panic. Folded weights
    /// and histogram counts saturate at `u64::MAX` on later ingest,
    /// observation, compaction, and queries (as rejection counters do),
    /// so even a crafted snapshot carrying `u64::MAX` there cannot make
    /// a later operation overflow.
    pub fn restore(config: Config, bytes: &[u8]) -> Result<Store, SnapshotError> {
        validate_config(&config).map_err(SnapshotError::Invalid)?;
        let mut reader = SnapshotReader { bytes, pos: 0 };
        if reader.take(SNAPSHOT_MAGIC.len())? != SNAPSHOT_MAGIC {
            return Err(SnapshotError::BadMagic);
        }
        let version = reader.u8()?;
        if version != SNAPSHOT_VERSION {
            return Err(SnapshotError::UnsupportedVersion(version));
        }
        let bound_count = reader.count(usize::MAX, 8, "histogram bound count")?;
        if bound_count != config.histogram_bounds.len() {
            return Err(SnapshotError::BoundsMismatch);
        }
        for &expected in &config.histogram_bounds {
            if reader.f64()?.to_bits() != expected.to_bits() {
                return Err(SnapshotError::BoundsMismatch);
            }
        }
        let mut counter = || reader.u64();
        let rejections = RejectionCounters {
            empty_name: counter()?,
            duplicate_label: counter()?,
            too_many_labels: counter()?,
            non_finite_value: counter()?,
            negative_counter: counter()?,
            negative_observation: counter()?,
            kind_mismatch: counter()?,
            cardinality_limit: counter()?,
            point_limit: counter()?,
            histogram_time_bucket_limit: counter()?,
        };
        // A series needs at least a name length, label count, kind byte
        // and entry count: 8 + 8 + 1 + 8 bytes.
        let series_count = reader.count(config.max_series, 25, "series count")?;
        let mut series = BTreeMap::new();
        for _ in 0..series_count {
            let name = reader.string("series name length")?;
            // Each label is two length-prefixed strings: at least 16 bytes.
            let label_count = reader.count(config.max_labels, 16, "label count")?;
            let mut labels = Vec::with_capacity(label_count);
            for _ in 0..label_count {
                let label_name = reader.string("label name length")?;
                let label_value = reader.string("label value length")?;
                labels.push((label_name, label_value));
            }
            let key = SeriesKey::new(name, labels)
                .map_err(|_| SnapshotError::Invalid("non-canonical series key"))?;
            let data = match reader.u8()? {
                kind @ (0 | 1) => {
                    let kind = if kind == 0 {
                        Kind::Counter
                    } else {
                        Kind::Gauge
                    };
                    // Each point is timestamp + value + weight + folded.
                    let point_count =
                        reader.count(config.max_points_per_series, 25, "point count")?;
                    if point_count == 0 {
                        return Err(SnapshotError::Invalid("series with no points"));
                    }
                    let mut points = Vec::with_capacity(point_count);
                    for _ in 0..point_count {
                        let point = Point {
                            timestamp_ms: reader.i64()?,
                            value: reader.f64()?,
                            weight: reader.u64()?,
                            folded: match reader.u8()? {
                                0 => false,
                                1 => true,
                                _ => return Err(SnapshotError::Invalid("folded flag")),
                            },
                        };
                        if points
                            .last()
                            .is_some_and(|prev: &Point| prev.timestamp_ms >= point.timestamp_ms)
                        {
                            return Err(SnapshotError::Invalid("point timestamps not increasing"));
                        }
                        let valid = match (kind, point.folded) {
                            (Kind::Counter, false) => {
                                point.weight == 1 && point.value.is_finite() && point.value >= 0.0
                            }
                            (Kind::Gauge, false) => point.weight == 1 && point.value.is_finite(),
                            (Kind::Gauge, true) => point.weight >= 1 && !point.value.is_nan(),
                            _ => false,
                        };
                        if !valid {
                            return Err(SnapshotError::Invalid("point violates kind invariants"));
                        }
                        points.push(point);
                    }
                    SeriesData::Points { kind, points }
                }
                2 => {
                    let counts_len = config.histogram_bounds.len() + 1;
                    // Each time bucket is a start plus counts_len counts.
                    let bucket_count = reader.count(
                        config.max_histogram_time_buckets_per_series,
                        8 + 8 * counts_len,
                        "histogram time bucket count",
                    )?;
                    if bucket_count == 0 {
                        return Err(SnapshotError::Invalid("histogram series with no buckets"));
                    }
                    let mut buckets = BTreeMap::new();
                    for _ in 0..bucket_count {
                        let start = reader.i64()?;
                        let mut counts = Vec::with_capacity(counts_len);
                        for _ in 0..counts_len {
                            counts.push(reader.u64()?);
                        }
                        if counts.iter().all(|&count| count == 0) {
                            return Err(SnapshotError::Invalid("empty histogram time bucket"));
                        }
                        if buckets.insert(start, counts).is_some() {
                            return Err(SnapshotError::Invalid("duplicate histogram bucket"));
                        }
                    }
                    SeriesData::Histogram { buckets }
                }
                _ => return Err(SnapshotError::Invalid("unknown series kind")),
            };
            if series.insert(key, data).is_some() {
                return Err(SnapshotError::Invalid("duplicate series"));
            }
        }
        if reader.remaining() != 0 {
            return Err(SnapshotError::TrailingBytes);
        }
        Ok(Store {
            config,
            series,
            rejections,
        })
    }

    /// Merge another node's snapshot (bytes from [`Store::snapshot`])
    /// into this store: the sans-IO core a cluster-wide aggregation
    /// tier needs. The transport that carries the bytes is integration
    /// work; the merge semantics live here.
    ///
    /// - **Atomic**: the snapshot is fully decoded and validated first
    ///   (the same validation as [`Store::restore`], including the
    ///   histogram-bounds match). A corrupt, truncated, or
    ///   version-mismatched snapshot returns the [`SnapshotError`] and
    ///   changes nothing.
    /// - **Idempotent**: merging the same snapshot twice adds nothing
    ///   the second time. A point identical to the stored one (same
    ///   series, timestamp, value, weight, and folded state), and a
    ///   histogram time bucket with identical counts at the same bucket
    ///   start, count as `duplicates`, so a node re-pushing after a
    ///   disconnect cannot double-count. (Histogram counts are never
    ///   added together, and folded gauge aggregates are never summed,
    ///   for exactly this reason: without provenance, summing would
    ///   double-count every re-push.)
    /// - **Deterministic conflicts, stored data wins**: an incoming
    ///   point at a stored timestamp with a different value (or weight
    ///   / folded state), a histogram bucket with different counts, or
    ///   a series whose kind differs from the stored series under the
    ///   same key is skipped and counted in `conflicts`, never
    ///   silently overwritten -- a counter must not go backwards under
    ///   a reader because another node reported an older reading.
    /// - **Bounds hold**: this store's caps apply exactly as for
    ///   ingest. A new series past `max_series`, a series with more
    ///   than `max_labels` labels, points past
    ///   `max_points_per_series`, and histogram time buckets past
    ///   `max_histogram_time_buckets_per_series` are dropped and
    ///   counted in the report, never silent. Incoming series are
    ///   processed in key order, so which series win a nearly-full cap
    ///   is deterministic. Caps are this store's, not the sender's: a
    ///   snapshot taken under looser caps merges what fits and reports
    ///   the rest. Retention is not applied here (merge has no `now`,
    ///   exactly like ingest); merged data is subject to the next
    ///   [`Store::compact`] like ingested data.
    ///
    /// The sender's rejection counters are not merged: they describe
    /// the sender's producers, and merging them would double-count on
    /// every re-push.
    pub fn merge_snapshot(&mut self, bytes: &[u8]) -> Result<MergeReport, SnapshotError> {
        // Decode under this store's config but with the caps lifted:
        // restore's caps would reject the whole snapshot, while merge
        // must drop-and-count what does not fit. Allocation stays
        // bounded by the input length (every count is checked against
        // the remaining bytes), and the histogram bounds must still
        // match exactly or bucket counts would change meaning.
        let mut decode_config = self.config.clone();
        decode_config.max_series = usize::MAX;
        decode_config.max_labels = usize::MAX;
        decode_config.max_points_per_series = usize::MAX;
        decode_config.max_histogram_time_buckets_per_series = usize::MAX;
        let incoming = Store::restore(decode_config, bytes)?;

        let mut report = MergeReport::default();
        for (key, data) in incoming.series {
            let incoming_len = match &data {
                SeriesData::Points { points, .. } => points.len(),
                SeriesData::Histogram { buckets } => buckets.len(),
            };
            if let Some(existing) = self.series.get(&key) {
                if existing.kind() != data.kind() {
                    report.conflicts += incoming_len;
                    continue;
                }
            } else if key.labels.len() > self.config.max_labels
                || self.series.len() >= self.config.max_series
            {
                report.series_dropped += 1;
                report.dropped += incoming_len;
                continue;
            }
            let is_new = !self.series.contains_key(&key);
            let existing = self.series.entry(key).or_insert_with(|| match &data {
                SeriesData::Points { kind, .. } => SeriesData::Points {
                    kind: *kind,
                    points: Vec::new(),
                },
                SeriesData::Histogram { .. } => SeriesData::Histogram {
                    buckets: BTreeMap::new(),
                },
            });
            if is_new {
                report.series_added += 1;
            }
            match (existing, data) {
                (
                    SeriesData::Points { points, .. },
                    SeriesData::Points {
                        points: incoming_points,
                        ..
                    },
                ) => {
                    let limit = self.config.max_points_per_series;
                    for point in incoming_points {
                        match points.binary_search_by_key(&point.timestamp_ms, |p| p.timestamp_ms) {
                            Ok(i) if points[i] == point => report.duplicates += 1,
                            Ok(_) => report.conflicts += 1,
                            Err(_) if points.len() >= limit => report.dropped += 1,
                            Err(i) => {
                                points.insert(i, point);
                                report.points_added += 1;
                            }
                        }
                    }
                }
                (
                    SeriesData::Histogram { buckets },
                    SeriesData::Histogram {
                        buckets: incoming_buckets,
                    },
                ) => {
                    let limit = self.config.max_histogram_time_buckets_per_series;
                    for (start, counts) in incoming_buckets {
                        match buckets.get(&start) {
                            Some(stored) if *stored == counts => report.duplicates += 1,
                            Some(_) => report.conflicts += 1,
                            None if buckets.len() >= limit => report.dropped += 1,
                            None => {
                                buckets.insert(start, counts);
                                report.histogram_buckets_added += 1;
                            }
                        }
                    }
                }
                _ => unreachable!("kind checked above"),
            }
        }
        Ok(report)
    }
}

/// What one [`Store::merge_snapshot`] call did with the incoming
/// snapshot, so nothing merged, deduplicated, conflicted, or dropped is
/// silent. Every incoming point and histogram time bucket is counted in
/// exactly one of `points_added` / `histogram_buckets_added`,
/// `duplicates`, `conflicts`, or `dropped`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MergeReport {
    /// New series created in this store.
    pub series_added: usize,
    /// Incoming series skipped whole because they would exceed the
    /// series cap or the label cap (their points/buckets are also in
    /// `dropped`).
    pub series_dropped: usize,
    /// Counter/gauge points inserted at new timestamps.
    pub points_added: usize,
    /// Histogram time buckets inserted at new bucket starts.
    pub histogram_buckets_added: usize,
    /// Incoming points/buckets identical to what is already stored
    /// (same series, timestamp/bucket start, and value/counts): a
    /// re-push after a disconnect lands here, not as new data.
    pub duplicates: usize,
    /// Incoming points/buckets that disagree with stored data -- a
    /// different value, weight, or folded state at a stored timestamp,
    /// different counts at a stored histogram bucket start, or a kind
    /// mismatch for the whole series. The stored data wins; see
    /// [`Store::merge_snapshot`].
    pub conflicts: usize,
    /// Incoming points/buckets refused by a cap (series, label,
    /// per-series point, or per-series histogram time-bucket cap).
    pub dropped: usize,
}

/// A rollout-analysis threshold rule, as referenced by a Deployment's
/// `rollout.analysis` (the API field itself is a child Issue).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AnalysisRule {
    /// Breach when the measured value is strictly above this.
    pub threshold: f64,
    /// Evaluation window ending at `now`.
    pub window_ms: i64,
    /// Minimum samples (requests, observations) before any verdict other
    /// than insufficient-data is allowed.
    pub min_samples: u64,
}

/// The three distinct analysis outcomes. Keeping insufficient-data separate
/// from healthy is the point: the controller must never roll back — or
/// declare a rollout good — on no data.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Verdict {
    Healthy { value: f64, samples: u64 },
    Breach { value: f64, samples: u64 },
    InsufficientData { samples: u64 },
}

/// Pure verdict from a measured value and its sample count. A non-finite
/// threshold is an invalid rule, not a verdict: `value > NaN` is false, so
/// without the guard a NaN threshold would declare every rollout healthy
/// (and -inf would breach everything). It yields insufficient-data, which
/// neither rolls back nor declares the rollout good.
pub fn evaluate(value: Option<f64>, samples: u64, rule: &AnalysisRule) -> Verdict {
    match value {
        Some(value)
            if samples >= rule.min_samples && value.is_finite() && rule.threshold.is_finite() =>
        {
            if value > rule.threshold {
                Verdict::Breach { value, samples }
            } else {
                Verdict::Healthy { value, samples }
            }
        }
        _ => Verdict::InsufficientData { samples },
    }
}

/// Error-rate analysis over the rule's window ending at `now_ms`. The
/// sample count is the total-request increase, so a window with a handful
/// of requests cannot breach however bad its ratio looks.
pub fn evaluate_error_ratio(
    store: &Store,
    errors: &SeriesKey,
    total: &SeriesKey,
    rule: &AnalysisRule,
    now_ms: i64,
) -> Verdict {
    // Saturating: the window start underflows at now_ms = i64::MIN.
    let start = now_ms.saturating_sub(rule.window_ms);
    let samples = store
        .increase(total, start, now_ms)
        .map(|inc| inc.max(0.0) as u64)
        .unwrap_or(0);
    let ratio = store.error_ratio(errors, total, start, now_ms);
    evaluate(ratio, samples, rule)
}

/// Quantile (e.g. p99 latency) analysis over the rule's window.
///
/// A quantile in the `+Inf` bucket is censored: only a lower bound is
/// known, and the true quantile is above it by an unknown amount.
/// Treating that bound as an exact measurement would declare Healthy
/// whenever the threshold sits above the highest finite bound, however
/// bad the true tail is -- the same broken safety property as a NaN
/// threshold. So a censored quantile can only breach, and only when
/// the lower bound itself is strictly above the threshold (then the
/// true quantile certainly is too); otherwise it is insufficient-data,
/// never healthy.
pub fn evaluate_quantile(
    store: &Store,
    key: &SeriesKey,
    q: f64,
    rule: &AnalysisRule,
    now_ms: i64,
) -> Verdict {
    // Saturating: the window start underflows at now_ms = i64::MIN.
    let start = now_ms.saturating_sub(rule.window_ms);
    let samples = store.observation_count(key, start, now_ms);
    match store.quantile_estimate(key, q, start, now_ms) {
        Some((lower_bound, true)) => {
            if samples >= rule.min_samples
                && rule.threshold.is_finite()
                && lower_bound > rule.threshold
            {
                Verdict::Breach {
                    value: lower_bound,
                    samples,
                }
            } else {
                Verdict::InsufficientData { samples }
            }
        }
        estimate => evaluate(estimate.map(|(value, _)| value), samples, rule),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> SeriesKey {
        SeriesKey::new(name, vec![]).unwrap()
    }

    fn labeled(name: &str, k: &str, v: &str) -> SeriesKey {
        SeriesKey::new(name, vec![(k.to_string(), v.to_string())]).unwrap()
    }

    fn counter(store: &mut Store, key: &SeriesKey, ts: i64, value: f64) {
        store
            .ingest(Sample {
                key: key.clone(),
                kind: Kind::Counter,
                timestamp_ms: ts,
                value,
            })
            .unwrap();
    }

    fn approx(actual: f64, expected: f64, eps: f64) {
        assert!(
            (actual - expected).abs() <= eps,
            "expected {expected} +/- {eps}, got {actual}"
        );
    }

    #[test]
    fn builds() {}

    #[test]
    fn labels_are_canonicalised() {
        let a = SeriesKey::new(
            "m",
            vec![
                ("b".to_string(), "2".to_string()),
                ("a".to_string(), "1".to_string()),
            ],
        )
        .unwrap();
        let b = SeriesKey::new(
            "m",
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "2".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(a, b);
        assert!(SeriesKey::new(
            "m",
            vec![
                ("a".to_string(), "1".to_string()),
                ("a".to_string(), "2".to_string()),
            ]
        )
        .is_err());
        assert!(SeriesKey::new("", vec![]).is_err());
    }

    #[test]
    fn rate_corrects_counter_resets() {
        let mut store = Store::new(Config::default());
        let k = key("requests_total");
        counter(&mut store, &k, 0, 100.0);
        counter(&mut store, &k, 10_000, 160.0);
        // Restart: counter resets, then climbs to 30 by t=20s. Increase is
        // 60 + 30 = 90 over 20s, not (30-100)/20 (negative) and not 60/20
        // (ignoring the post-reset climb).
        counter(&mut store, &k, 20_000, 30.0);
        approx(store.increase(&k, 0, 20_000).unwrap(), 90.0, 1e-9);
        approx(store.rate(&k, 0, 20_000).unwrap(), 4.5, 1e-9);
        // A single point is no basis for a rate.
        assert_eq!(store.rate(&k, 0, 0), None);
        assert_eq!(store.rate(&key("missing"), 0, 20_000), None);
    }

    #[test]
    fn out_of_order_and_redelivery_are_idempotent() {
        let mut store = Store::new(Config::default());
        let k = key("c");
        counter(&mut store, &k, 10_000, 50.0);
        counter(&mut store, &k, 0, 10.0);
        counter(&mut store, &k, 10_000, 50.0); // redelivery replaces
        approx(store.increase(&k, 0, 10_000).unwrap(), 40.0, 1e-9);
    }

    #[test]
    fn error_ratio_needs_a_moving_total() {
        let mut store = Store::new(Config::default());
        let (errors, total) = (key("errors"), key("total"));
        counter(&mut store, &errors, 0, 0.0);
        counter(&mut store, &errors, 10_000, 5.0);
        counter(&mut store, &total, 0, 0.0);
        counter(&mut store, &total, 10_000, 100.0);
        approx(
            store.error_ratio(&errors, &total, 0, 10_000).unwrap(),
            0.05,
            1e-9,
        );
        // No requests in this window: undefined, not 0.
        assert_eq!(store.error_ratio(&errors, &total, 20_000, 30_000), None);
    }

    #[test]
    fn quantile_within_one_bucket_width_of_truth() {
        let mut store = Store::new(Config::default());
        let k = key("latency_seconds");
        // Uniform observations 0.001..=1.000 (1000 samples): true p50 is
        // ~0.500, true p99 is ~0.990. Buckets around them are [0.25,0.5],
        // [0.5,1.0], so results must land within one bucket width (0.5).
        for i in 1..=1000 {
            store.observe(k.clone(), 0, i as f64 / 1000.0).unwrap();
        }
        let p50 = store.quantile(&k, 0.50, 0, 0).unwrap();
        let p99 = store.quantile(&k, 0.99, 0, 0).unwrap();
        approx(p50, 0.500, 0.5);
        approx(p99, 0.990, 0.5);
        assert!(p99 > p50, "p99 {p99} must exceed p50 {p50}");
        assert_eq!(store.observation_count(&k, 0, 0), 1000);
        assert_eq!(store.quantile(&k, 0.99, 10_000_000, 20_000_000), None);
        assert_eq!(store.quantile(&k, 1.5, 0, 0), None);
    }

    #[test]
    fn quantile_interpolates_inside_bucket() {
        // Fine buckets make interpolation checkable exactly: 100 samples
        // uniform in (0, 1], bounds every 0.1 -> p50 interpolates to ~0.5,
        // not to a bucket edge (0.4 or 0.6 would fail this bound).
        let config = Config {
            histogram_bounds: (1..=10).map(|i| i as f64 / 10.0).collect(),
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("latency");
        for i in 1..=100 {
            store.observe(k.clone(), 0, i as f64 / 100.0).unwrap();
        }
        approx(store.quantile(&k, 0.50, 0, 0).unwrap(), 0.50, 0.05);
        approx(store.quantile(&k, 0.99, 0, 0).unwrap(), 0.99, 0.05);
    }

    #[test]
    fn retention_drops_old_data_and_frees_cardinality() {
        let config = Config {
            retention_ms: 10_000,
            raw_retention_ms: 10_000,
            max_series: 1,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let old = labeled("m", "pod", "old");
        counter(&mut store, &old, 0, 1.0);
        // Cap is full: a new label set is refused while the old one lives.
        assert!(matches!(
            store.ingest(Sample {
                key: labeled("m", "pod", "new"),
                kind: Kind::Counter,
                timestamp_ms: 20_000,
                value: 1.0,
            }),
            Err(IngestError::CardinalityLimit { .. })
        ));
        let report = store.compact(20_000);
        assert_eq!(report.points_dropped, 1);
        assert_eq!(report.series_dropped, 1);
        assert_eq!(store.series_count(), 0);
        // Budget freed: the new series is now accepted.
        counter(&mut store, &labeled("m", "pod", "new"), 20_000, 1.0);
        assert_eq!(store.series_count(), 1);
    }

    #[test]
    fn cardinality_cap_rejects_new_series_but_not_existing() {
        let config = Config {
            max_series: 2,
            ..Config::default()
        };
        let mut store = Store::new(config);
        counter(&mut store, &labeled("m", "pod", "a"), 0, 1.0);
        counter(&mut store, &labeled("m", "pod", "b"), 0, 1.0);
        // Label explosion: each new pod value would be a new series.
        assert!(matches!(
            store.ingest(Sample {
                key: labeled("m", "pod", "c"),
                kind: Kind::Counter,
                timestamp_ms: 0,
                value: 1.0,
            }),
            Err(IngestError::CardinalityLimit { limit: 2 })
        ));
        // Existing series are unaffected by the cap.
        counter(&mut store, &labeled("m", "pod", "a"), 1_000, 2.0);
        assert_eq!(store.series_count(), 2);
    }

    #[test]
    fn downsampling_folds_old_points() {
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let gauge = key("load");
        for (ts, v) in [(0, 1.0), (2_000, 2.0), (4_000, 3.0), (6_000, 4.0)] {
            store
                .ingest(Sample {
                    key: gauge.clone(),
                    kind: Kind::Gauge,
                    timestamp_ms: ts,
                    value: v,
                })
                .unwrap();
        }
        let report = store.compact(20_000);
        assert_eq!(report.points_downsampled, 3); // 4 points -> 1 bucket mean
        approx(store.gauge_mean(&gauge, 0, 10_000).unwrap(), 2.5, 1e-9);
    }

    #[test]
    fn rejects_bad_samples_without_mutating() {
        let mut store = Store::new(Config::default());
        let k = key("c");
        counter(&mut store, &k, 0, 10.0);
        for (kind, value, want) in [
            (Kind::Counter, f64::NAN, IngestError::NonFiniteValue),
            (Kind::Counter, -1.0, IngestError::NegativeCounter),
            (
                Kind::Gauge,
                1.0,
                IngestError::KindMismatch {
                    existing: Kind::Counter,
                    got: Kind::Gauge,
                },
            ),
        ] {
            assert_eq!(
                store.ingest(Sample {
                    key: k.clone(),
                    kind,
                    timestamp_ms: 1_000,
                    value,
                }),
                Err(want)
            );
        }
        assert!(store.observe(k.clone(), 1_000, 0.1).is_err());
        counter(&mut store, &k, 10_000, 20.0);
        approx(store.increase(&k, 0, 10_000).unwrap(), 10.0, 1e-9);
    }

    #[test]
    fn analysis_verdicts_breach_healthy_insufficient() {
        let rule = AnalysisRule {
            threshold: 0.05,
            window_ms: 60_000,
            min_samples: 100,
        };
        assert_eq!(
            evaluate(Some(0.20), 500, &rule),
            Verdict::Breach {
                value: 0.20,
                samples: 500
            }
        );
        assert_eq!(
            evaluate(Some(0.01), 500, &rule),
            Verdict::Healthy {
                value: 0.01,
                samples: 500
            }
        );
        // Exactly at the threshold is not a breach (strictly above).
        assert!(matches!(
            evaluate(Some(0.05), 500, &rule),
            Verdict::Healthy { .. }
        ));
        // A terrible ratio on too few samples must not roll anything back.
        assert_eq!(
            evaluate(Some(1.0), 3, &rule),
            Verdict::InsufficientData { samples: 3 }
        );
        assert_eq!(
            evaluate(None, 0, &rule),
            Verdict::InsufficientData { samples: 0 }
        );
    }

    fn gauge(store: &mut Store, key: &SeriesKey, ts: i64, value: f64) {
        store
            .ingest(Sample {
                key: key.clone(),
                kind: Kind::Gauge,
                timestamp_ms: ts,
                value,
            })
            .unwrap();
    }

    #[test]
    fn gauge_downsampling_survives_repeated_compaction_straddling_a_bucket() {
        // Regression (review of PR #2): periodic compaction sweeps the raw
        // cutoff across a bucket, so the first compaction folds only part
        // of it. The folded bucket must keep sum+count; folding its mean
        // together with the remaining raw point as equal-weight samples
        // gave 45.0 instead of the true mean 30.0.
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("load");
        gauge(&mut store, &k, 0, 0.0);
        gauge(&mut store, &k, 2_000, 0.0);
        gauge(&mut store, &k, 8_000, 90.0);
        store.compact(15_000); // folds (0, 0) and (2_000, 0); 8_000 still raw
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
        store.compact(20_000); // re-folds the bucket together with 90.0
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
        // A third compaction over the fully folded bucket changes nothing.
        store.compact(30_000);
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
    }

    #[test]
    fn gauge_late_point_into_folded_bucket_keeps_true_mean() {
        // A late out-of-order point landing in an already-folded bucket
        // (accepted per docs/metrics.md) must join the aggregate with its
        // own weight, both before and after the next compaction.
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("load");
        gauge(&mut store, &k, 0, 0.0);
        gauge(&mut store, &k, 2_000, 0.0);
        store.compact(20_000); // bucket [0, 10_000) folded: sum 0, count 2
        gauge(&mut store, &k, 8_000, 90.0); // late point, same bucket
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
        store.compact(30_000); // re-fold aggregate + late point
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
        // A late point exactly on the folded bucket's timestamp joins the
        // aggregate too instead of replacing it: (0 + 90 + 30) / 4 = 30.
        gauge(&mut store, &k, 0, 30.0);
        approx(store.gauge_mean(&k, 0, 10_000).unwrap(), 30.0, 1e-9);
    }

    #[test]
    fn negative_histogram_observation_is_rejected_without_mutating() {
        let mut store = Store::new(Config::default());
        let k = key("latency_seconds");
        assert_eq!(
            store.observe(k.clone(), 0, -5.0),
            Err(IngestError::NegativeObservation)
        );
        // No series was created and nothing is queryable.
        assert_eq!(store.series_count(), 0);
        assert_eq!(store.observation_count(&k, 0, 0), 0);
        assert_eq!(store.quantile(&k, 0.99, 0, 0), None);
        // On an existing series the rejection leaves counts untouched, and
        // zero remains a valid observation.
        store.observe(k.clone(), 0, 0.0).unwrap();
        assert_eq!(
            store.observe(k.clone(), 0, -0.001),
            Err(IngestError::NegativeObservation)
        );
        assert_eq!(store.observation_count(&k, 0, 0), 1);
    }

    #[test]
    fn non_finite_threshold_is_insufficient_data_never_a_verdict() {
        // Regression (review of PR #2): `value > NaN` is false, so a NaN
        // threshold used to declare Healthy; -inf would breach everything
        // and +inf would pass everything. An invalid rule must do neither.
        for threshold in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let rule = AnalysisRule {
                threshold,
                window_ms: 60_000,
                min_samples: 100,
            };
            assert_eq!(
                evaluate(Some(0.9), 1_000, &rule),
                Verdict::InsufficientData { samples: 1_000 },
                "threshold {threshold} must not produce a verdict"
            );
        }
    }

    #[test]
    fn analysis_over_store_error_ratio_and_p99() {
        let mut store = Store::new(Config::default());
        let (errors, total) = (key("errors"), key("total"));
        counter(&mut store, &errors, 0, 0.0);
        counter(&mut store, &errors, 60_000, 50.0);
        counter(&mut store, &total, 0, 0.0);
        counter(&mut store, &total, 60_000, 500.0);
        let rule = AnalysisRule {
            threshold: 0.05,
            window_ms: 60_000,
            min_samples: 100,
        };
        // 10% errors over 500 requests: breach.
        assert!(matches!(
            evaluate_error_ratio(&store, &errors, &total, &rule, 60_000),
            Verdict::Breach { samples: 500, .. }
        ));
        // Same store, window after the data: insufficient, never breach.
        assert_eq!(
            evaluate_error_ratio(&store, &errors, &total, &rule, 600_000),
            Verdict::InsufficientData { samples: 0 }
        );

        let latency = key("latency_seconds");
        for _ in 0..200 {
            store.observe(latency.clone(), 60_000, 2.0).unwrap();
        }
        let p99_rule = AnalysisRule {
            threshold: 1.0,
            ..rule
        };
        assert!(matches!(
            evaluate_quantile(&store, &latency, 0.99, &p99_rule, 60_000),
            Verdict::Breach { samples: 200, .. }
        ));
    }

    #[test]
    fn gauge_late_point_on_single_sample_folded_bucket_joins_it() {
        // Regression (review of PR #2): a bucket folded from exactly one
        // sample has weight 1, so distinguishing folded buckets by
        // `weight > 1` made it look like a raw point, and a late point
        // on the bucket timestamp replaced it instead of joining the
        // aggregate: mean 25.0 instead of the true 20.0.
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("load");
        gauge(&mut store, &k, 2_000, 10.0);
        gauge(&mut store, &k, 12_000, 20.0);
        // Folds bucket [0, 10_000) from the single 2_000 sample to an
        // aggregate at t=0 (sum 10, weight 1), and [10_000, 20_000)
        // likewise at t=10_000.
        store.compact(30_000);
        approx(store.gauge_mean(&k, 0, 20_000).unwrap(), 15.0, 1e-9);
        // A new late sample at the bucket timestamp is not a redelivery
        // of the 2_000 sample; it joins the aggregate: (10+20+30)/3.
        gauge(&mut store, &k, 0, 30.0);
        approx(store.gauge_mean(&k, 0, 20_000).unwrap(), 20.0, 1e-9);
        // And it survives the next compaction's re-fold.
        store.compact(40_000);
        approx(store.gauge_mean(&k, 0, 20_000).unwrap(), 20.0, 1e-9);
    }

    #[test]
    fn censored_quantile_never_declares_healthy() {
        // Regression (review of PR #2): 200 observations of 100.0 with
        // default bounds put p99 in the +Inf bucket, where `quantile`
        // returns the lower bound 10.0. Treating that bound as exact
        // declared Healthy against a 20.0 threshold although the true
        // p99 is 100.0.
        let mut store = Store::new(Config::default());
        let k = key("latency_seconds");
        for _ in 0..200 {
            store.observe(k.clone(), 0, 100.0).unwrap();
        }
        // The documented lower-bound return of `quantile` itself stands.
        approx(store.quantile(&k, 0.99, 0, 0).unwrap(), 10.0, 1e-9);
        let rule = |threshold: f64| AnalysisRule {
            threshold,
            window_ms: 60_000,
            min_samples: 100,
        };
        // Threshold above the highest finite bound: the data cannot
        // prove healthy (true p99 is far above), so insufficient-data.
        assert_eq!(
            evaluate_quantile(&store, &k, 0.99, &rule(20.0), 0),
            Verdict::InsufficientData { samples: 200 }
        );
        // Threshold exactly at the bound: the bound is not strictly
        // above it, so still no verdict either way.
        assert_eq!(
            evaluate_quantile(&store, &k, 0.99, &rule(10.0), 0),
            Verdict::InsufficientData { samples: 200 }
        );
        // Threshold below the bound: the lower bound alone proves the
        // true quantile breaches.
        assert_eq!(
            evaluate_quantile(&store, &k, 0.99, &rule(5.0), 0),
            Verdict::Breach {
                value: 10.0,
                samples: 200
            }
        );
        // Below min_samples even a provable breach stays insufficient.
        let strict = AnalysisRule {
            min_samples: 201,
            ..rule(5.0)
        };
        assert_eq!(
            evaluate_quantile(&store, &k, 0.99, &strict, 0),
            Verdict::InsufficientData { samples: 200 }
        );
        // An uncensored quantile still declares healthy normally.
        let fast = key("fast_seconds");
        for _ in 0..200 {
            store.observe(fast.clone(), 0, 0.05).unwrap();
        }
        assert!(matches!(
            evaluate_quantile(&store, &fast, 0.99, &rule(1.0), 0),
            Verdict::Healthy { samples: 200, .. }
        ));
    }

    #[test]
    fn point_cap_bounds_distinct_timestamps_but_not_existing_points() {
        // Regression (fleetr-metrics#3): the cardinality cap bounded
        // distinct label sets, but one existing series accepted points at
        // arbitrarily many distinct timestamps, including far-future ones
        // retention compaction cannot drop.
        let config = Config {
            retention_ms: 10_000,
            raw_retention_ms: 10_000,
            max_points_per_series: 3,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("c");
        counter(&mut store, &k, 0, 10.0);
        counter(&mut store, &k, 1_000, 20.0);
        counter(&mut store, &k, 2_000, 30.0);
        // At the cap, every new distinct timestamp is refused without
        // mutating, near or far-future alike.
        for ts in [3_000, i64::MAX] {
            assert_eq!(
                store.ingest(Sample {
                    key: k.clone(),
                    kind: Kind::Counter,
                    timestamp_ms: ts,
                    value: 40.0,
                }),
                Err(IngestError::PointLimit { limit: 3 })
            );
        }
        approx(store.increase(&k, 0, 2_000).unwrap(), 20.0, 1e-9);
        // Already-stored timestamps keep working at the cap (redelivery
        // replaces), and other series are unaffected.
        counter(&mut store, &k, 2_000, 35.0);
        approx(store.increase(&k, 0, 2_000).unwrap(), 25.0, 1e-9);
        counter(&mut store, &key("other"), 3_000, 1.0);
        // Compaction dropping the old points frees space again.
        store.compact(20_000);
        counter(&mut store, &k, 20_000, 100.0);
        assert_eq!(store.increase(&k, 0, 20_000), None); // one point only
    }

    #[test]
    fn point_cap_does_not_block_joining_a_folded_gauge_bucket() {
        // Growth is capped, joining an existing folded bucket is not: it
        // stores no new point.
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            max_points_per_series: 2,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("load");
        gauge(&mut store, &k, 0, 0.0);
        gauge(&mut store, &k, 2_000, 0.0);
        store.compact(20_000); // folds to one aggregate point at t=0
        gauge(&mut store, &k, 20_000, 60.0); // second point: at the cap
                                             // A late point on the folded bucket's timestamp joins it.
        gauge(&mut store, &k, 0, 90.0);
        approx(store.gauge_mean(&k, 0, 0).unwrap(), 30.0, 1e-9);
        // But a new distinct timestamp is still refused.
        assert_eq!(
            store.ingest(Sample {
                key: k.clone(),
                kind: Kind::Gauge,
                timestamp_ms: 30_000,
                value: 1.0,
            }),
            Err(IngestError::PointLimit { limit: 2 })
        );
    }

    #[test]
    fn histogram_time_bucket_cap_bounds_distinct_buckets_but_not_existing() {
        // Histogram counterpart of the point cap: observations in
        // arbitrarily many distinct time buckets must not grow one
        // series without bound.
        let config = Config {
            retention_ms: 120_000,
            raw_retention_ms: 120_000,
            max_histogram_time_buckets_per_series: 2,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("latency_seconds");
        store.observe(k.clone(), 0, 0.1).unwrap();
        store.observe(k.clone(), 60_000, 0.1).unwrap();
        // At the cap, new time buckets are refused without mutating,
        // including a far-future bucket retention cannot drop.
        for ts in [120_000, i64::MAX] {
            assert_eq!(
                store.observe(k.clone(), ts, 0.1),
                Err(IngestError::HistogramTimeBucketLimit { limit: 2 })
            );
        }
        assert_eq!(store.observation_count(&k, 0, 120_000), 2);
        // Observations in already-stored time buckets keep counting at
        // the cap, and other series are unaffected.
        store.observe(k.clone(), 1_000, 0.1).unwrap();
        assert_eq!(store.observation_count(&k, 0, 120_000), 3);
        store.observe(key("other_seconds"), 120_000, 0.1).unwrap();
        // Compaction dropping the old time buckets frees space again.
        store.compact(240_000);
        assert_eq!(store.observation_count(&k, 0, 120_000), 0);
        store.observe(k.clone(), 240_000, 0.1).unwrap();
        assert_eq!(store.observation_count(&k, 240_000, 240_000), 1);
    }

    #[test]
    fn extreme_timestamps_do_not_overflow() {
        // Caller-supplied timestamps at the i64 extremes must be stored
        // or rejected, never panic on bucket/cutoff arithmetic.
        let mut store = Store::new(Config::default());
        let gauge_key = key("load");
        gauge(&mut store, &gauge_key, i64::MIN, 1.0);
        gauge(&mut store, &gauge_key, i64::MAX, 2.0);
        let latency = key("latency_seconds");
        store.observe(latency.clone(), i64::MIN, 0.1).unwrap();
        store.observe(latency.clone(), i64::MAX, 0.1).unwrap();
        assert_eq!(store.observation_count(&latency, i64::MIN, i64::MAX), 2);
        store.compact(i64::MIN);
        store.compact(i64::MAX);
        // The far-future point survives compaction at i64::MAX (retention
        // cannot drop it; the per-series cap is what bounds such data).
        approx(
            store.gauge_mean(&gauge_key, i64::MAX, i64::MAX).unwrap(),
            2.0,
            1e-9,
        );
    }

    #[test]
    fn gauge_folding_near_i64_min_does_not_overflow_and_keeps_mean() {
        // Regression (review of PR #4): the folded bucket timestamp
        // `bucket * width` underflows for points near i64::MIN, because
        // the true bucket start lies below i64::MIN. It must saturate
        // to i64::MIN instead of panicking, and the mean must survive.
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 1_000,
            downsample_bucket_ms: 300_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let k = key("load");
        gauge(&mut store, &k, i64::MIN, 10.0);
        gauge(&mut store, &k, i64::MIN + 1, 20.0);
        store.compact(i64::MIN + 2_000);
        approx(
            store.gauge_mean(&k, i64::MIN, i64::MAX).unwrap(),
            15.0,
            1e-9,
        );
        // The folded point sits at the saturated bucket start.
        approx(
            store.gauge_mean(&k, i64::MIN, i64::MIN).unwrap(),
            15.0,
            1e-9,
        );
    }

    #[test]
    fn rate_over_extreme_span_does_not_overflow() {
        // Regression (review of PR #4): `last - first` overflows for a
        // counter spanning i64::MIN..=i64::MAX. The span is 2^64 - 1 ms,
        // so an increase of 1000 is a rate of about 5.421e-14 per second:
        // tiny but positive, never a panic or a wrapped negative span.
        let mut store = Store::new(Config::default());
        let k = key("requests_total");
        counter(&mut store, &k, i64::MIN, 0.0);
        counter(&mut store, &k, i64::MAX, 1_000.0);
        let rate = store.rate(&k, i64::MIN, i64::MAX).unwrap();
        approx(rate, 5.421_010_862_427_522e-14, 1e-20);
    }

    #[test]
    fn evaluators_at_i64_min_do_not_overflow() {
        // The evaluation window start `now - window_ms` underflows at
        // now = i64::MIN; it must saturate, yielding insufficient-data
        // on an empty store rather than panicking.
        let store = Store::new(Config::default());
        let rule = AnalysisRule {
            threshold: 0.5,
            window_ms: 60_000,
            min_samples: 1,
        };
        assert_eq!(
            evaluate_error_ratio(&store, &key("errors"), &key("total"), &rule, i64::MIN),
            Verdict::InsufficientData { samples: 0 }
        );
        assert_eq!(
            evaluate_quantile(&store, &key("latency"), 0.99, &rule, i64::MIN),
            Verdict::InsufficientData { samples: 0 }
        );
    }

    #[test]
    fn every_rejection_reason_increments_exactly_its_own_counter() {
        // Small caps so every limit reason is reachable in one store.
        let config = Config {
            max_series: 3,
            max_labels: 1,
            max_points_per_series: 2,
            max_histogram_time_buckets_per_series: 1,
            histogram_bucket_ms: 1_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let mut expected = RejectionCounters::default();
        assert_eq!(store.rejection_counters(), expected);
        // After each rejection, exactly the named counter may have moved:
        // comparing the whole struct catches a reason wired to the wrong
        // counter, which a final "each is 1" check could not.
        macro_rules! only {
            ($field:ident) => {{
                expected.$field += 1;
                assert_eq!(store.rejection_counters(), expected);
            }};
        }

        // Key-construction rejections happen before ingest; the caller
        // reports them, and only those two reasons are recorded that way.
        let err = SeriesKey::new("", vec![]).unwrap_err();
        assert_eq!(err, IngestError::EmptyName);
        store.record_key_rejection(&err);
        only!(empty_name);
        let err = SeriesKey::new(
            "m",
            vec![
                ("a".to_string(), "1".to_string()),
                ("a".to_string(), "2".to_string()),
            ],
        )
        .unwrap_err();
        assert!(matches!(err, IngestError::DuplicateLabel(_)));
        store.record_key_rejection(&err);
        only!(duplicate_label);
        // A non-key error passed to record_key_rejection must not count:
        // ingest/observe already count those when they return them.
        store.record_key_rejection(&IngestError::NonFiniteValue);
        assert_eq!(store.rejection_counters(), expected);

        let two_labels = SeriesKey::new(
            "m",
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "2".to_string()),
            ],
        )
        .unwrap();
        assert!(matches!(
            store.ingest(Sample {
                key: two_labels,
                kind: Kind::Counter,
                timestamp_ms: 0,
                value: 1.0,
            }),
            Err(IngestError::TooManyLabels { limit: 1 })
        ));
        only!(too_many_labels);

        assert_eq!(
            store.ingest(Sample {
                key: key("nan"),
                kind: Kind::Gauge,
                timestamp_ms: 0,
                value: f64::NAN,
            }),
            Err(IngestError::NonFiniteValue)
        );
        only!(non_finite_value);

        assert_eq!(
            store.ingest(Sample {
                key: key("neg"),
                kind: Kind::Counter,
                timestamp_ms: 0,
                value: -1.0,
            }),
            Err(IngestError::NegativeCounter)
        );
        only!(negative_counter);

        assert_eq!(
            store.observe(key("latency"), 0, -1.0),
            Err(IngestError::NegativeObservation)
        );
        only!(negative_observation);

        // Accepted samples increment nothing.
        let c = key("c");
        counter(&mut store, &c, 0, 1.0);
        assert_eq!(store.rejection_counters(), expected);

        assert!(matches!(
            store.ingest(Sample {
                key: c.clone(),
                kind: Kind::Gauge,
                timestamp_ms: 0,
                value: 1.0,
            }),
            Err(IngestError::KindMismatch { .. })
        ));
        only!(kind_mismatch);

        counter(&mut store, &c, 1_000, 2.0); // second point reaches the cap
        assert_eq!(store.rejection_counters(), expected);
        assert_eq!(
            store.ingest(Sample {
                key: c.clone(),
                kind: Kind::Counter,
                timestamp_ms: 2_000,
                value: 3.0,
            }),
            Err(IngestError::PointLimit { limit: 2 })
        );
        only!(point_limit);

        let h = key("h");
        store.observe(h.clone(), 0, 0.1).unwrap();
        assert_eq!(store.rejection_counters(), expected);
        assert_eq!(
            store.observe(h.clone(), 1_000, 0.1),
            Err(IngestError::HistogramTimeBucketLimit { limit: 1 })
        );
        only!(histogram_time_bucket_limit);

        // Third series fills the cardinality cap; a fourth is refused.
        gauge(&mut store, &key("g"), 0, 1.0);
        assert_eq!(store.rejection_counters(), expected);
        assert_eq!(
            store.ingest(Sample {
                key: key("x"),
                kind: Kind::Counter,
                timestamp_ms: 0,
                value: 1.0,
            }),
            Err(IngestError::CardinalityLimit { limit: 3 })
        );
        only!(cardinality_limit);

        // Every reason fired exactly once, and no rejected sample
        // mutated a series: only c, h, and g exist, with the accepted
        // points/observations only.
        assert_eq!(store.rejection_counters().total(), 10);
        assert_eq!(store.series_count(), 3);
        approx(store.increase(&c, 0, 2_000).unwrap(), 1.0, 1e-9);
        assert_eq!(store.observation_count(&h, 0, 1_000), 1);

        // A subsequent accepted sample still increments nothing.
        gauge(&mut store, &key("g"), 1_000, 2.0);
        assert_eq!(store.rejection_counters(), expected);
    }

    #[test]
    fn rejection_counter_samples_are_stable_and_ingest_idempotently() {
        // Distinct value per field, including zeros, so a swapped reason
        // label, a wrong order, or dropped zero counters all fail here.
        let counters = RejectionCounters {
            empty_name: 0,
            duplicate_label: 1,
            too_many_labels: 2,
            non_finite_value: 3,
            negative_counter: 0,
            negative_observation: 5,
            kind_mismatch: 6,
            cardinality_limit: 7,
            point_limit: 8,
            histogram_time_bucket_limit: 9,
        };
        let samples = counters.samples(1_000);
        let got: Vec<(&str, f64)> = samples
            .iter()
            .map(|s| {
                assert_eq!(s.key.name(), REJECTION_COUNTERS_METRIC);
                assert_eq!(s.kind, Kind::Counter);
                assert_eq!(s.timestamp_ms, 1_000);
                assert_eq!(s.key.labels().len(), 1);
                assert_eq!(s.key.labels()[0].0, "reason");
                (s.key.labels()[0].1.as_str(), s.value)
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("empty_name", 0.0),
                ("duplicate_label", 1.0),
                ("too_many_labels", 2.0),
                ("non_finite_value", 3.0),
                ("negative_counter", 0.0),
                ("negative_observation", 5.0),
                ("kind_mismatch", 6.0),
                ("cardinality_limit", 7.0),
                ("point_limit", 8.0),
                ("histogram_time_bucket_limit", 9.0),
            ]
        );

        // The samples ingest into a fresh default store without
        // rejection, and re-ingesting the same snapshot at the same
        // timestamp replaces points instead of double-counting: a later
        // snapshot's increase is measured from the original values.
        let mut consumer = Store::new(Config::default());
        for sample in counters.samples(1_000) {
            consumer.ingest(sample).unwrap();
        }
        for sample in counters.samples(1_000) {
            consumer.ingest(sample).unwrap();
        }
        assert_eq!(consumer.series_count(), 10);
        assert_eq!(consumer.rejection_counters().total(), 0);
        let later = RejectionCounters {
            point_limit: 11,
            ..counters
        };
        for sample in later.samples(2_000) {
            consumer.ingest(sample).unwrap();
        }
        let point_limit = labeled(REJECTION_COUNTERS_METRIC, "reason", "point_limit");
        approx(
            consumer.increase(&point_limit, 0, 2_000).unwrap(),
            3.0,
            1e-9,
        );
        let empty_name = labeled(REJECTION_COUNTERS_METRIC, "reason", "empty_name");
        approx(consumer.increase(&empty_name, 0, 2_000).unwrap(), 0.0, 1e-9);

        // The store-level accessor reports the store's own counters.
        let mut store = Store::new(Config::default());
        assert!(store
            .ingest(Sample {
                key: key("m"),
                kind: Kind::Counter,
                timestamp_ms: 0,
                value: -1.0,
            })
            .is_err());
        let from_store = store.rejection_counter_samples(500);
        assert_eq!(from_store, store.rejection_counters().samples(500));
        assert_eq!(
            from_store
                .iter()
                .find(|s| s.key.labels()[0].1 == "negative_counter")
                .unwrap()
                .value,
            1.0
        );
    }

    #[test]
    fn rejection_counters_survive_compact_dropping_series() {
        let config = Config {
            retention_ms: 10_000,
            raw_retention_ms: 10_000,
            max_series: 1,
            ..Config::default()
        };
        let mut store = Store::new(config);
        counter(&mut store, &labeled("m", "pod", "old"), 0, 1.0);
        assert!(matches!(
            store.ingest(Sample {
                key: labeled("m", "pod", "new"),
                kind: Kind::Counter,
                timestamp_ms: 20_000,
                value: 1.0,
            }),
            Err(IngestError::CardinalityLimit { .. })
        ));
        let before = store.rejection_counters();
        assert_eq!(before.cardinality_limit, 1);
        assert_eq!(before.total(), 1);

        // Compaction drops the only series and frees the cap, but the
        // counter is a lifetime total: resetting it here would hide the
        // producer that hit the cap.
        let report = store.compact(20_000);
        assert_eq!(report.series_dropped, 1);
        assert_eq!(store.series_count(), 0);
        assert_eq!(store.rejection_counters(), before);

        counter(&mut store, &labeled("m", "pod", "new"), 20_000, 1.0);
        assert_eq!(store.rejection_counters(), before);
    }

    #[test]
    fn rejection_counter_total_saturates_instead_of_overflowing() {
        // The fields are public, so this value is constructible even
        // though a store cannot reach it: a plain sum panics in debug
        // builds and wraps in release, while record() saturates.
        let counters = RejectionCounters {
            empty_name: u64::MAX,
            duplicate_label: 1,
            ..RejectionCounters::default()
        };
        assert_eq!(counters.total(), u64::MAX);

        // Saturation must not mask the ordinary sum.
        let counters = RejectionCounters {
            empty_name: 2,
            point_limit: 3,
            histogram_time_bucket_limit: 5,
            ..RejectionCounters::default()
        };
        assert_eq!(counters.total(), 10);
    }

    fn populated_store() -> Store {
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let requests = labeled("requests_total", "pod", "a");
        counter(&mut store, &requests, 0, 100.0);
        counter(&mut store, &requests, 10_000, 160.0);
        counter(&mut store, &requests, 20_000, 30.0); // reset
        let load = labeled("load", "pod", "a");
        gauge(&mut store, &load, 0, 1.0);
        gauge(&mut store, &load, 2_000, 3.0);
        gauge(&mut store, &load, 50_000, 2.0);
        let latency = key("latency_seconds");
        for value in [0.01, 0.2, 0.2, 30.0] {
            store.observe(latency.clone(), 0, value).unwrap();
        }
        store.observe(latency, 60_000, 0.5).unwrap();
        // Fold the old gauge points into a downsampled bucket, and record
        // a rejection, so the snapshot must carry both.
        store.compact(20_000);
        let _ = store.ingest(Sample {
            key: requests,
            kind: Kind::Counter,
            timestamp_ms: 30_000,
            value: -1.0,
        });
        store
    }

    #[test]
    fn snapshot_restore_round_trips_losslessly() {
        let store = populated_store();
        let bytes = store.snapshot();
        let restored = Store::restore(store.config.clone(), &bytes).unwrap();
        assert_eq!(restored.series_count(), 3);
        assert_eq!(restored.rejection_counters(), store.rejection_counters());
        assert_eq!(restored.rejection_counters().negative_counter, 1);
        // Queries answer identically, including the folded gauge bucket
        // (mean of 1.0 and 3.0) and the counter reset correction.
        let requests = labeled("requests_total", "pod", "a");
        approx(restored.increase(&requests, 0, 20_000).unwrap(), 90.0, 1e-9);
        let load = labeled("load", "pod", "a");
        approx(restored.gauge_mean(&load, 0, 10_000).unwrap(), 2.0, 1e-9);
        approx(restored.gauge_mean(&load, 0, 60_000).unwrap(), 2.0, 1e-9);
        let latency = key("latency_seconds");
        assert_eq!(restored.observation_count(&latency, 0, 120_000), 5);
        assert_eq!(
            restored.quantile(&latency, 0.99, 0, 120_000),
            store.quantile(&latency, 0.99, 0, 120_000)
        );
        // Byte-identical re-encode: nothing was dropped or normalised.
        assert_eq!(restored.snapshot(), bytes);
        // The restored store keeps ingesting under its config.
        let mut restored = restored;
        counter(&mut restored, &requests, 30_000, 40.0);
        approx(
            restored.increase(&requests, 0, 30_000).unwrap(),
            100.0,
            1e-9,
        );
    }

    #[test]
    fn snapshot_restore_empty_store() {
        let store = Store::new(Config::default());
        let restored = Store::restore(Config::default(), &store.snapshot()).unwrap();
        assert_eq!(restored.series_count(), 0);
        assert_eq!(restored.snapshot(), store.snapshot());
    }

    #[test]
    fn restore_rejects_bad_magic_version_truncation_and_trailing_bytes() {
        let store = populated_store();
        let bytes = store.snapshot();
        let mut bad = bytes.clone();
        bad[0] = b'X';
        assert_eq!(
            Store::restore(store.config.clone(), &bad).unwrap_err(),
            SnapshotError::BadMagic
        );
        let mut bad = bytes.clone();
        bad[4] = SNAPSHOT_VERSION + 1;
        assert_eq!(
            Store::restore(store.config.clone(), &bad).unwrap_err(),
            SnapshotError::UnsupportedVersion(SNAPSHOT_VERSION + 1)
        );
        // Every strict prefix is truncated (or bad magic for the empty
        // one): never a panic, never a partial store.
        for end in 0..bytes.len() {
            assert!(
                Store::restore(store.config.clone(), &bytes[..end]).is_err(),
                "prefix of {end} bytes must not restore"
            );
        }
        let mut bad = bytes.clone();
        bad.push(0);
        assert_eq!(
            Store::restore(store.config.clone(), &bad).unwrap_err(),
            SnapshotError::TrailingBytes
        );
    }

    /// A snapshot header (magic, version, default bounds, zero counters)
    /// followed by `tail`, for crafting corrupt bodies.
    fn snapshot_header() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.push(SNAPSHOT_VERSION);
        push_u64(&mut out, DEFAULT_HISTOGRAM_BOUNDS.len() as u64);
        for bound in DEFAULT_HISTOGRAM_BOUNDS {
            push_u64(&mut out, bound.to_bits());
        }
        for _ in 0..10 {
            push_u64(&mut out, 0);
        }
        out
    }

    #[test]
    fn restore_rejects_oversized_counts_without_allocating() {
        // A series count no input could back: rejected by the cap /
        // remaining-bytes check, not by trying to read that many series.
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, u64::MAX);
        assert_eq!(
            Store::restore(Config::default(), &bytes).unwrap_err(),
            SnapshotError::TooLarge("series count")
        );
        // One series claiming an absurd point count.
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_str(&mut bytes, "m");
        push_u64(&mut bytes, 0); // labels
        bytes.push(0); // counter
        push_u64(&mut bytes, u64::MAX);
        assert_eq!(
            Store::restore(Config::default(), &bytes).unwrap_err(),
            SnapshotError::TooLarge("point count")
        );
        // An absurd name length.
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_u64(&mut bytes, u64::MAX);
        assert!(matches!(
            Store::restore(Config::default(), &bytes).unwrap_err(),
            SnapshotError::TooLarge(_)
        ));
    }

    #[test]
    fn restore_respects_config_caps_and_bounds() {
        let store = populated_store();
        let bytes = store.snapshot();
        let base = store.config.clone();
        // 3 series, 1 label each, up to 3 points, 2 histogram buckets.
        for config in [
            Config {
                max_series: 2,
                ..base.clone()
            },
            Config {
                max_labels: 0,
                ..base.clone()
            },
            Config {
                max_points_per_series: 2,
                ..base.clone()
            },
            Config {
                max_histogram_time_buckets_per_series: 1,
                ..base.clone()
            },
        ] {
            assert!(
                matches!(
                    Store::restore(config, &bytes).unwrap_err(),
                    SnapshotError::TooLarge(_)
                ),
                "a tighter cap must reject the snapshot"
            );
        }
        let config = Config {
            histogram_bounds: vec![0.1, 1.0],
            ..base
        };
        assert_eq!(
            Store::restore(config, &bytes).unwrap_err(),
            SnapshotError::BoundsMismatch
        );
    }

    #[test]
    fn restore_rejects_invariant_violations() {
        // Folded counter point: ingest/compact can never produce one.
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_str(&mut bytes, "m");
        push_u64(&mut bytes, 0);
        bytes.push(0); // counter
        push_u64(&mut bytes, 1);
        bytes.extend_from_slice(&0i64.to_le_bytes());
        push_u64(&mut bytes, 1.0f64.to_bits());
        push_u64(&mut bytes, 2); // weight
        bytes.push(1); // folded
        assert!(matches!(
            Store::restore(Config::default(), &bytes).unwrap_err(),
            SnapshotError::Invalid(_)
        ));
        // Unknown kind byte. (Long name so the series-count
        // remaining-bytes floor does not reject it first.)
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_str(&mut bytes, "metric_name_long_enough");
        push_u64(&mut bytes, 0);
        bytes.push(9);
        assert!(matches!(
            Store::restore(Config::default(), &bytes).unwrap_err(),
            SnapshotError::Invalid(_)
        ));
    }

    #[test]
    fn restore_never_panics_on_single_byte_corruption() {
        // Every single-byte flip of a valid snapshot either restores
        // (a counter or count byte) or errors; it must never panic.
        let store = populated_store();
        let bytes = store.snapshot();
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 0xFF;
            let _ = Store::restore(store.config.clone(), &bad);
        }
    }

    #[test]
    fn restore_rejects_invalid_config_instead_of_returning_a_panicking_store() {
        // Store::new panics on these configs; restore must not return Ok
        // with one (histogram_bucket_ms: 0 divided by zero in observe).
        let bytes = Store::new(Config::default()).snapshot();
        for config in [
            Config {
                histogram_bucket_ms: 0,
                ..Config::default()
            },
            Config {
                histogram_bounds: Vec::new(),
                ..Config::default()
            },
            Config {
                histogram_bounds: vec![1.0, 1.0],
                ..Config::default()
            },
            Config {
                retention_ms: 0,
                ..Config::default()
            },
            Config {
                downsample_bucket_ms: 0,
                ..Config::default()
            },
            Config {
                max_series: 0,
                ..Config::default()
            },
        ] {
            assert!(
                matches!(
                    Store::restore(config, &bytes).unwrap_err(),
                    SnapshotError::Invalid(_)
                ),
                "an invalid config must be rejected, not restored"
            );
        }
    }

    /// A snapshot with one gauge series "m": folded points at t=0
    /// (weight `u64::MAX`) and t=1_000 (weight 1).
    fn max_weight_gauge_snapshot() -> Vec<u8> {
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_str(&mut bytes, "m");
        push_u64(&mut bytes, 0); // labels
        bytes.push(1); // gauge
        push_u64(&mut bytes, 2);
        for (timestamp_ms, value, weight) in [(0i64, 10.0f64, u64::MAX), (1_000, 2.0, 1)] {
            bytes.extend_from_slice(&timestamp_ms.to_le_bytes());
            push_u64(&mut bytes, value.to_bits());
            push_u64(&mut bytes, weight);
            bytes.push(1); // folded
        }
        bytes
    }

    #[test]
    fn restored_max_folded_weight_saturates_instead_of_overflowing() {
        let config = Config {
            retention_ms: 1_000_000,
            raw_retention_ms: 10_000,
            downsample_bucket_ms: 10_000,
            ..Config::default()
        };
        // Ingesting onto the folded bucket and querying the mean must
        // not overflow the weight (debug builds panicked on `+= 1`).
        let mut store = Store::restore(config.clone(), &max_weight_gauge_snapshot()).unwrap();
        gauge(&mut store, &key("m"), 0, 1.0);
        let mean = store.gauge_mean(&key("m"), 0, 1_000).unwrap();
        assert!(mean.is_finite() && mean >= 0.0, "mean was {mean}");
        // Compaction re-folding both points sums the weights: saturate.
        let mut store = Store::restore(config, &max_weight_gauge_snapshot()).unwrap();
        store.compact(20_000);
        let mean = store.gauge_mean(&key("m"), 0, 1_000).unwrap();
        assert!(mean.is_finite() && mean >= 0.0, "mean was {mean}");
        // The saturated weight round-trips unchanged.
        let restored = Store::restore(Config::default(), &store.snapshot()).unwrap();
        assert_eq!(restored.snapshot(), store.snapshot());
    }

    #[test]
    fn restored_max_histogram_count_saturates_instead_of_overflowing() {
        // One histogram series "h", one time bucket, first count u64::MAX.
        let mut bytes = snapshot_header();
        push_u64(&mut bytes, 1);
        push_str(&mut bytes, "h");
        push_u64(&mut bytes, 0); // labels
        bytes.push(2); // histogram
        push_u64(&mut bytes, 1); // time buckets
        bytes.extend_from_slice(&0i64.to_le_bytes());
        push_u64(&mut bytes, u64::MAX);
        for _ in 0..DEFAULT_HISTOGRAM_BOUNDS.len() {
            push_u64(&mut bytes, 0);
        }
        let mut store = Store::restore(Config::default(), &bytes).unwrap();
        // Observing into the saturated bucket, counting, and quantile
        // queries must saturate, not overflow.
        store.observe(key("h"), 0, 0.001).unwrap();
        assert_eq!(store.observation_count(&key("h"), 0, 0), u64::MAX);
        assert!(store.quantile(&key("h"), 0.5, 0, 0).is_some());
    }

    #[test]
    fn merge_snapshot_is_idempotent_with_exact_counts() {
        let mut source = Store::new(Config::default());
        counter(&mut source, &key("c"), 0, 10.0);
        counter(&mut source, &key("c"), 10_000, 25.0);
        counter(&mut source, &key("d"), 0, 1.0);
        source.observe(key("h"), 0, 0.02).unwrap();
        let bytes = source.snapshot();

        let mut store = Store::new(Config::default());
        counter(&mut store, &key("c"), 0, 10.0); // already have this point
        let first = store.merge_snapshot(&bytes).unwrap();
        assert_eq!(
            first,
            MergeReport {
                series_added: 2, // d and h; c already existed
                series_dropped: 0,
                points_added: 2,
                histogram_buckets_added: 1,
                duplicates: 1,
                conflicts: 0,
                dropped: 0,
            }
        );
        let after_first = store.snapshot();
        // Re-push after a disconnect: everything is a duplicate, the
        // store is byte-identical, no point or count doubles.
        let second = store.merge_snapshot(&bytes).unwrap();
        assert_eq!(
            second,
            MergeReport {
                series_added: 0,
                series_dropped: 0,
                points_added: 0,
                histogram_buckets_added: 0,
                duplicates: 4,
                conflicts: 0,
                dropped: 0,
            }
        );
        assert_eq!(store.snapshot(), after_first);
        assert_eq!(store.observation_count(&key("h"), 0, 0), 1);
    }

    #[test]
    fn merge_conflict_keeps_stored_point_and_counts_it() {
        let mut source = Store::new(Config::default());
        counter(&mut source, &key("c"), 10_000, 5.0); // older/lower reading
        counter(&mut source, &key("c"), 20_000, 60.0);
        let mut store = Store::new(Config::default());
        counter(&mut store, &key("c"), 0, 0.0);
        counter(&mut store, &key("c"), 10_000, 50.0);
        let report = store.merge_snapshot(&source.snapshot()).unwrap();
        assert_eq!(report.conflicts, 1);
        assert_eq!(report.points_added, 1);
        // Stored 50 wins over incoming 5: increase is 50 + 10, not
        // 5 + 55 (overwrite) and never goes backwards.
        approx(store.increase(&key("c"), 0, 20_000).unwrap(), 60.0, 1e-9);

        // Kind mismatch for the whole series: every incoming point is a
        // conflict, nothing merges.
        let mut gauge_source = Store::new(Config::default());
        gauge(&mut gauge_source, &key("c"), 30_000, 1.0);
        gauge(&mut gauge_source, &key("c"), 40_000, 2.0);
        let report = store.merge_snapshot(&gauge_source.snapshot()).unwrap();
        assert_eq!(report.conflicts, 2);
        assert_eq!(report.points_added, 0);
        approx(store.increase(&key("c"), 0, 40_000).unwrap(), 60.0, 1e-9);
    }

    #[test]
    fn merge_corrupt_snapshot_is_atomic() {
        let mut source = Store::new(Config::default());
        counter(&mut source, &key("c"), 0, 10.0);
        let good = source.snapshot();

        let mut store = Store::new(Config::default());
        counter(&mut store, &key("existing"), 0, 1.0);
        let before = store.snapshot();

        let mut truncated = good.clone();
        truncated.truncate(good.len() - 1);
        // Truncation surfaces as Truncated or, when a count no longer
        // fits the remaining bytes, TooLarge -- restore's existing
        // kinds; either way nothing is merged.
        assert!(matches!(
            store.merge_snapshot(&truncated),
            Err(SnapshotError::Truncated | SnapshotError::TooLarge(_))
        ));
        let mut bad_version = good.clone();
        bad_version[4] = SNAPSHOT_VERSION + 1;
        assert_eq!(
            store.merge_snapshot(&bad_version),
            Err(SnapshotError::UnsupportedVersion(SNAPSHOT_VERSION + 1))
        );
        let mut trailing = good.clone();
        trailing.push(0);
        assert_eq!(
            store.merge_snapshot(&trailing),
            Err(SnapshotError::TrailingBytes)
        );
        assert_eq!(store.merge_snapshot(b"nope"), Err(SnapshotError::BadMagic));
        // Nothing changed through any of the failures.
        assert_eq!(store.snapshot(), before);
    }

    #[test]
    fn merge_enforces_series_label_point_and_bucket_caps() {
        // Series cap: 1 stored + 3 incoming, cap 2 -> one new series
        // fits (key order: a before b before c), the rest drop counted.
        let config = Config {
            max_series: 2,
            ..Config::default()
        };
        let mut source = Store::new(Config::default());
        for name in ["a", "b", "c"] {
            counter(&mut source, &key(name), 0, 1.0);
            counter(&mut source, &key(name), 1_000, 2.0);
        }
        let mut store = Store::new(config);
        counter(&mut store, &key("z"), 0, 9.0);
        let report = store.merge_snapshot(&source.snapshot()).unwrap();
        assert_eq!(report.series_added, 1);
        assert_eq!(report.series_dropped, 2);
        assert_eq!(report.points_added, 2);
        assert_eq!(report.dropped, 4);
        assert_eq!(store.series_count(), 2);
        assert!(store.increase(&key("a"), 0, 1_000).is_some());
        assert!(store.increase(&key("b"), 0, 1_000).is_none());

        // Label cap: a snapshot taken under looser caps drops the
        // over-labelled series instead of rejecting the whole merge.
        let config = Config {
            max_labels: 1,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let mut source = Store::new(Config::default());
        let two_labels = SeriesKey::new(
            "m",
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "2".to_string()),
            ],
        )
        .unwrap();
        counter(&mut source, &two_labels, 0, 1.0);
        counter(&mut source, &key("ok"), 0, 1.0);
        let report = store.merge_snapshot(&source.snapshot()).unwrap();
        assert_eq!(report.series_added, 1);
        assert_eq!(report.series_dropped, 1);
        assert_eq!(report.dropped, 1);

        // Per-series point cap and histogram bucket cap.
        let config = Config {
            max_points_per_series: 2,
            max_histogram_time_buckets_per_series: 1,
            ..Config::default()
        };
        let mut store = Store::new(config);
        let mut source = Store::new(Config::default());
        for ts in [0, 1_000, 2_000] {
            counter(&mut source, &key("c"), ts, ts as f64);
        }
        source.observe(key("h"), 0, 0.02).unwrap();
        source.observe(key("h"), 60_000, 0.02).unwrap();
        let report = store.merge_snapshot(&source.snapshot()).unwrap();
        assert_eq!(report.points_added, 2);
        assert_eq!(report.histogram_buckets_added, 1);
        assert_eq!(report.dropped, 2);
    }

    #[test]
    fn merged_counter_queries_match_direct_ingest_across_a_reset() {
        // The reset (160 -> 30) exists only in the incoming snapshot.
        let points = [(0, 100.0), (10_000, 160.0), (20_000, 30.0), (30_000, 45.0)];
        let mut direct = Store::new(Config::default());
        for (ts, value) in points {
            counter(&mut direct, &key("c"), ts, value);
        }
        let mut source = Store::new(Config::default());
        for (ts, value) in &points[1..] {
            counter(&mut source, &key("c"), *ts, *value);
        }
        let mut merged = Store::new(Config::default());
        counter(&mut merged, &key("c"), 0, 100.0);
        counter(&mut merged, &key("c"), 10_000, 160.0);
        merged.merge_snapshot(&source.snapshot()).unwrap();

        assert_eq!(
            merged.increase(&key("c"), 0, 30_000),
            direct.increase(&key("c"), 0, 30_000)
        );
        assert_eq!(
            merged.rate(&key("c"), 0, 30_000),
            direct.rate(&key("c"), 0, 30_000)
        );
        // 60 (pre-reset) + 30 (reset climb) + 15 = 105.
        approx(merged.increase(&key("c"), 0, 30_000).unwrap(), 105.0, 1e-9);
    }

    #[test]
    fn merge_histogram_bucket_conflict_keeps_stored_counts() {
        let mut source = Store::new(Config::default());
        source.observe(key("h"), 0, 0.02).unwrap();
        source.observe(key("h"), 0, 0.02).unwrap();
        let mut store = Store::new(Config::default());
        store.observe(key("h"), 0, 0.02).unwrap();
        // Same bucket start, different counts: conflict, not summed --
        // summing would double-count a re-push.
        let report = store.merge_snapshot(&source.snapshot()).unwrap();
        assert_eq!(report.conflicts, 1);
        assert_eq!(report.histogram_buckets_added, 0);
        assert_eq!(store.observation_count(&key("h"), 0, 0), 1);
    }
}

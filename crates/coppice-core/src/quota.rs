//! Deterministic fixed-point quota arithmetic.
//!
//! This module is the single implementation of the quota model's arithmetic
//! (ADR 0005), with representation and algorithms decided in
//! `docs/decisions/0019-deterministic-quota-arithmetic.md`. It is called from
//! two places with very different requirements:
//!
//! - the Raft apply loop (charging and true-up), where every operation must be
//!   bit-deterministic across replicas, platforms, and binary versions; and
//! - the scheduler (penalty and effective-score computation), which is derived
//!   state where `f64` is tolerable.
//!
//! Everything that touches replicated state — [`CostUnits`], [`DecayPolicy`],
//! [`UsageState`], [`CostWeights`], [`PriorityMultiplier`], charging and
//! true-up — is pure integer arithmetic: saturating, `u128` intermediates,
//! truncation (floor) rounding, no floats anywhere. Only [`penalty`] and
//! [`over_quota_ratio`] use `f64`, and their results must never be written
//! back into commands, state, or snapshots.
//!
//! The load-bearing invariant is **exact decay composition**:
//! `decay(decay(u, n1), n2) == decay(u, n1 + n2)` for all inputs, because
//! usage decays lazily and the number of hops between two points in time
//! depends on which commands happened to touch an entity. Composition holds
//! here *by construction* — decay is literally the n-fold iteration of a
//! single per-tick step — and the property tests in
//! `tests/quota_properties.rs` guard that any future fast path preserves it.

use std::fmt;
use std::num::ParseIntError;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::resource::Resources;
use crate::time::{Duration, Timestamp};

/// Micro-cost-units per cost unit: all [`CostUnits`] values count in µCU.
pub const MICRO_PER_COST_UNIT: u64 = 1_000_000;

/// A quantity of cost or accumulated usage, in micro-cost-units (µCU).
///
/// All arithmetic is saturating; overflow pins at `u64::MAX` (maximal usage,
/// hence maximal penalty) rather than wrapping or panicking. See ADR 0019 for
/// the overflow-horizon analysis behind the µCU scale.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CostUnits(pub u64);

impl CostUnits {
    pub const ZERO: CostUnits = CostUnits(0);
    pub const MAX: CostUnits = CostUnits(u64::MAX);

    pub fn saturating_add(self, other: CostUnits) -> CostUnits {
        CostUnits(self.0.saturating_add(other.0))
    }

    pub fn saturating_sub(self, other: CostUnits) -> CostUnits {
        CostUnits(self.0.saturating_sub(other.0))
    }

    pub fn is_zero(self) -> bool {
        self.0 == 0
    }
}

/// Errors from validating replicated quota policy.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PolicyError {
    #[error("tick must be positive, got {0}")]
    NonPositiveTick(Duration),
    #[error("decay_per_tick {0} exceeds maximum {max} (λ too close to 1)", max = DecayPolicy::MAX_DECAY_PER_TICK)]
    DecayTooSlow(u64),
}

/// Replicated decay policy: tick length and per-tick retention factor (ADR 0019).
///
/// The per-tick factor λ is Q0.64 fixed point (`decay_per_tick / 2^64`). It
/// is derived from the human-facing half-life by config *tooling* at
/// policy-authoring time — `decay_per_tick = round(2^64 · 2^(-tick/half_life))`
/// — so no transcendental function ever runs in the state machine; replicas
/// only need to agree on these two integers, which replication guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecayPolicy {
    /// Tick length. Must be positive.
    pub tick: Duration,
    /// Per-tick retention factor λ as Q0.64: the fraction of usage kept per
    /// tick is `decay_per_tick / 2^64`. Must not exceed
    /// [`DecayPolicy::MAX_DECAY_PER_TICK`].
    pub decay_per_tick: u64,
}

impl DecayPolicy {
    /// Upper bound on `decay_per_tick`: λ ≤ 1 − 2⁻¹⁶, which bounds the
    /// iterations needed to decay any value to zero (≈ 64/(−log₂ λ), worst
    /// case ~2.9M) so no legal policy turns a lazy-decay touch into unbounded
    /// work in the apply loop.
    pub const MAX_DECAY_PER_TICK: u64 = u64::MAX - ((1 << 48) - 1); // 2^64 - 2^48

    /// The default policy: 60 s ticks, 24 h half-life (1440 ticks), i.e.
    /// `decay_per_tick = round(2^64 · 2^(-1/1440))`. λ¹⁴⁴⁰ = 0.5 − 1.6×10⁻¹⁷.
    pub const DEFAULT: DecayPolicy = DecayPolicy {
        tick: Duration::from_secs(60),
        decay_per_tick: 18_437_866_829_417_916_986,
    };

    pub fn validate(&self) -> Result<(), PolicyError> {
        if !self.tick.is_positive() {
            return Err(PolicyError::NonPositiveTick(self.tick));
        }
        if self.decay_per_tick > Self::MAX_DECAY_PER_TICK {
            return Err(PolicyError::DecayTooSlow(self.decay_per_tick));
        }
        Ok(())
    }

    /// The absolute tick index containing an instant. Euclidean division
    /// floors toward −∞, so it is well-defined for pre-epoch times. Absolute
    /// indices (rather than relative Δt) make timestamp-level decay splits sum
    /// exactly: `(i(b) − i(a)) + (i(c) − i(b)) = i(c) − i(a)`.
    ///
    /// Panics if the policy's tick is zero; [`validate`](DecayPolicy::validate)
    /// rejects that, and replicated policy is validated before it lands.
    pub fn tick_index(&self, at: Timestamp) -> i64 {
        at.as_micros().div_euclid(self.tick.as_micros())
    }

    /// Whole ticks elapsed from `from` to `to`, clamped at zero.
    ///
    /// The clamp is the clock-skew rule (ADR 0019): command timestamps come
    /// from different leaders and may regress; a regressed timestamp decays
    /// nothing rather than time-travelling.
    pub fn elapsed_ticks(&self, from: Timestamp, to: Timestamp) -> u64 {
        // Indices span at most the i64 range / tick, so the difference of two
        // indices cannot overflow i64's width in practice; saturate to be
        // airtight at the extremes.
        let dn = self.tick_index(to).saturating_sub(self.tick_index(from));
        dn.max(0) as u64
    }

    /// Decay `usage` by `ticks` ticks: the `ticks`-fold iteration of the
    /// per-tick step `u ← ⌊u · λ⌋` (truncation rounding).
    ///
    /// This must remain *literally* the iterated step. Iteration is a
    /// semigroup action of (ℕ, +), which is what makes the composition
    /// invariant exact; a closed-form or squaring fast path with per-call
    /// rounding would break it. Work is bounded: the loop short-circuits at
    /// zero, which floor-multiplication reaches within ~64/(−log₂ λ) ticks.
    pub fn decay_ticks(&self, usage: CostUnits, ticks: u64) -> CostUnits {
        let lambda = self.decay_per_tick as u128;
        let mut u = usage.0;
        for _ in 0..ticks {
            if u == 0 {
                break;
            }
            u = ((u as u128 * lambda) >> 64) as u64;
        }
        CostUnits(u)
    }

    /// Decay `usage` across the whole ticks elapsed between two instants.
    pub fn decay_between(&self, usage: CostUnits, from: Timestamp, to: Timestamp) -> CostUnits {
        self.decay_ticks(usage, self.elapsed_ticks(from, to))
    }
}

/// A quota entity's replicated usage accumulator: the
/// `(accumulated_usage, last_update_timestamp)` pair of ADR 0005.
///
/// Timestamps are carried in committed commands (never wall clock read during
/// apply). Every mutation first brings the accumulator forward to the
/// command's tick ([`UsageState::touch`]), so decay is lazy but exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageState {
    pub usage: CostUnits,
    pub last_update: Timestamp,
}

impl UsageState {
    /// A fresh accumulator, zero usage as of `created_at`.
    pub fn new(created_at: Timestamp) -> UsageState {
        UsageState {
            usage: CostUnits::ZERO,
            last_update: created_at,
        }
    }

    /// Bring the accumulator forward to a command timestamp.
    ///
    /// A timestamp at or before the stored one (clock skew across leader
    /// changes, or the same tick) decays nothing and never moves
    /// `last_update` backwards, so a decay interval can never be applied
    /// twice.
    pub fn touch(&mut self, at: Timestamp, policy: &DecayPolicy) {
        self.usage = policy.decay_between(self.usage, self.last_update, at);
        self.last_update = self.last_update.max(at);
    }

    /// Decay to the command's tick, then add a charge (saturating).
    pub fn charge(&mut self, amount: CostUnits, at: Timestamp, policy: &DecayPolicy) {
        self.touch(at, policy);
        self.usage = self.usage.saturating_add(amount);
    }

    /// Decay to the command's tick, then subtract a refund (saturating, so
    /// accumulated rounding in a decayed refund can never underflow).
    pub fn refund(&mut self, amount: CostUnits, at: Timestamp, policy: &DecayPolicy) {
        self.touch(at, policy);
        self.usage = self.usage.saturating_sub(amount);
    }

    /// Apply a true-up adjustment from [`true_up`].
    pub fn settle(&mut self, adjustment: TrueUp, at: Timestamp, policy: &DecayPolicy) {
        match adjustment {
            TrueUp::Refund(amount) => self.refund(amount, at, policy),
            TrueUp::Surcharge(amount) => self.charge(amount, at, policy),
        }
    }
}

/// Replicated cost weights: Q32.32 fixed-point µCU per (resource unit ×
/// second), one per dimension of [`Resources`]. New resource dimensions
/// (GPUs, licenses) are priced by adding weight fields, not by changing the
/// representation. Q32.32 spans ~2.3×10⁻¹⁰ µCU (per-byte rates) to ~4×10⁹
/// µCU per unit-second.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CostWeights {
    /// µCU per (milli-CPU × second), Q32.32.
    pub per_cpu_milli_second: u64,
    /// µCU per (byte of memory × second), Q32.32.
    pub per_memory_byte_second: u64,
    /// µCU per (byte of disk × second), Q32.32.
    pub per_disk_byte_second: u64,
}

/// A job's priority class: the small integer users choose on submit. It is
/// the key into the replicated `priority_multipliers` table (which prices
/// it, ADR 0019/0021) and the scheduler-side `age_weights` table (ADR 0047),
/// and the value ADR 0044 §4's class rule compares. Carries no meaning on
/// its own — a class the policy does not price is rejected at submit.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct PriorityClass(pub i32);

impl fmt::Display for PriorityClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<i32> for PriorityClass {
    fn from(class: i32) -> PriorityClass {
        PriorityClass(class)
    }
}

impl FromStr for PriorityClass {
    type Err = ParseIntError;

    fn from_str(s: &str) -> Result<PriorityClass, ParseIntError> {
        s.parse().map(PriorityClass)
    }
}

/// Replicated priority multiplier, Q32.32. The user-facing [`PriorityClass`]
/// is mapped to a multiplier by a policy table outside this module;
/// arithmetic only ever sees the resolved fixed-point value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PriorityMultiplier(pub u64);

impl PriorityMultiplier {
    /// Multiplier of exactly 1×.
    pub const ONE: PriorityMultiplier = PriorityMultiplier(1 << 32);

    /// An exact integer multiple (e.g. `from_integer(3)` = 3×).
    pub fn from_integer(n: u32) -> PriorityMultiplier {
        PriorityMultiplier((n as u64) << 32)
    }

    /// Compose two Q32.32 multipliers (saturating). Used at placement to fold
    /// the policy's unbounded-runtime multiplier into a job's effective
    /// multiplier (ADR 0029); everything downstream — charge, true-up,
    /// surcharge — then prices at the folded rate with no further arithmetic.
    pub fn saturating_mul(self, other: PriorityMultiplier) -> PriorityMultiplier {
        let scaled = (self.0 as u128).saturating_mul(other.0 as u128) >> 32;
        PriorityMultiplier(u64::try_from(scaled).unwrap_or(u64::MAX))
    }
}

/// A refund fraction of exactly 1: true-up returns the entire unused charge
/// (the pre-ADR 0029 behaviour, and still the rule for platform-attributable
/// outcomes, attempts that never ran, and jobs with no declared bound).
pub const FULL_REFUND_MILLI: u32 = 1000;

/// Default refund fraction: 750 milli (ADR 0029). With the default 2.0×
/// unbounded-runtime multiplier this prices declared bounds cheaper than
/// unbounded up to 5× the expected runtime.
pub const DEFAULT_REFUND_FRACTION_MILLI: u32 = 750;

/// Default length of the intervals an unbounded job's runtime is charged in:
/// 30 minutes (ADR 0046).
pub const DEFAULT_UNBOUNDED_CHARGE_INTERVAL_S: u64 = 1800;

/// Default unbounded-runtime multiplier: 2.0 in Q32.32 (ADR 0029).
pub const DEFAULT_UNBOUNDED_RUNTIME_MULTIPLIER: PriorityMultiplier = PriorityMultiplier(2 << 32);

/// Default preemptibility discount: 0.75 in Q32.32 (ADR 0044 §1), folded into
/// an effectively preemptible attempt's charge multiplier at placement.
pub const DEFAULT_PREEMPTIBLE_MULTIPLIER: PriorityMultiplier = PriorityMultiplier(3 << 30);

/// The cost *rate* of a resource request, in µCU per second: the weighted sum
/// over dimensions, each term `⌊quantity · weight / 2³²⌋`, saturating.
pub fn resource_rate(requests: &Resources, weights: &CostWeights) -> u64 {
    let term = |quantity: u128, weight: u64| (quantity * weight as u128) >> 32;
    let rate = term(requests.cpu_millis as u128, weights.per_cpu_milli_second)
        + term(requests.memory.as_u128(), weights.per_memory_byte_second)
        + term(requests.disk.as_u128(), weights.per_disk_byte_second);
    u64::try_from(rate).unwrap_or(u64::MAX)
}

/// Round a runtime up to whole seconds — the charge-side and true-up-side
/// rounding, chosen identically so a job that runs exactly its declared
/// runtime trues up to exactly zero.
///
/// A negative runtime prices as zero. [`Duration`] is signed (it is the
/// difference of two timestamps, and those regress), but a negative *runtime*
/// is meaningless; clamping is what stops one from reinterpreting as a
/// ~584 000-year charge on the way through `u64`.
pub fn runtime_seconds_ceil(runtime: Duration) -> u64 {
    let micros = runtime.as_micros().max(0) as u64;
    micros.div_ceil(MICRO_PER_COST_UNIT)
}

/// Compute cost from an already-computed rate.
///
/// Formula: `cost = rate × runtime_seconds × priority_multiplier`, computed in
/// `u128` with a single `>> 32` for the Q32.32 multiplier, saturating. True-up
/// uses this with the rate stored in the [`ChargeRecord`]'s attempt, so a
/// policy edit mid-flight never reprices an in-flight charge (ADR 0019).
pub fn cost_from_rate(
    rate_ucu_per_second: u64,
    runtime_seconds: u64,
    multiplier: PriorityMultiplier,
) -> CostUnits {
    let scaled = (rate_ucu_per_second as u128)
        .saturating_mul(runtime_seconds as u128)
        .saturating_mul(multiplier.0 as u128);
    CostUnits(u64::try_from(scaled >> 32).unwrap_or(u64::MAX))
}

/// A job's scalar cost (ADR 0005):
/// `cost = resource_rate × runtime_seconds × priority_multiplier`.
pub fn job_cost(
    requests: &Resources,
    weights: &CostWeights,
    runtime_seconds: u64,
    multiplier: PriorityMultiplier,
) -> CostUnits {
    cost_from_rate(
        resource_rate(requests, weights),
        runtime_seconds,
        multiplier,
    )
}

/// The replicated record of a placement charge, kept on the attempt so its
/// terminal resolution can true up against what was actually consumed.
///
/// A bounded job (declared `max_runtime`) is charged once, at placement, for
/// its whole declared runtime. A job with no declared bound is charged in
/// fixed intervals instead (ADR 0046): one interval at placement, then one
/// more each time its runtime reaches the end of what it has paid for, each
/// interval charged up front. Either way the true-up at terminal resolution
/// settles the cumulative [`amount`](Self::amount) against the actual cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChargeRecord {
    /// Everything charged to every ancestor so far: the full job cost for a
    /// bounded job, or the sum of every interval charged for an unbounded
    /// one.
    pub amount: CostUnits,
    /// Timestamp of the most recent charge — the placement command, or the
    /// latest interval renewal. The true-up's refund decays from here — for
    /// interval charging, the part of it within the most recent tranche; see
    /// [`ChargeInterval::prior_charged_at`] for the rest.
    pub charged_at: Timestamp,
    /// Parts-per-thousand of the unused charge that a retaining true-up
    /// refunds (ADR 0029). Captured from policy at charge time — a mid-flight
    /// policy edit never reprices — and recorded as [`FULL_REFUND_MILLI`]
    /// when the job declared no `max_runtime`, since the interval it paid
    /// ahead for is the platform's billing cadence, not the user's claim.
    pub refund_fraction_milli: u32,
    /// Interval charging for a job with no declared `max_runtime`
    /// (ADR 0046); `None` for a bounded job's single up-front charge.
    pub interval: Option<ChargeInterval>,
}

/// How an unbounded job's runtime is being paid for (ADR 0046): in intervals
/// of a fixed length, each charged up front.
///
/// Captured from `policy.unbounded_charge_interval_s` at placement, so a
/// policy edit mid-flight never re-chunks an in-flight attempt — the same
/// rule as the recorded rate, multiplier, and refund fraction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChargeInterval {
    /// Interval length in seconds; always positive.
    pub seconds: u64,
    /// Intervals charged so far, placement's included: always ≥ 1. Also the
    /// compare-and-set token a renewal proposal carries, so a duplicate
    /// proposal across a leader change is a no-op.
    pub paid: u32,
    /// The amount the most recent charge added: the placement's one interval
    /// at first, then each renewal's tranche (several intervals after a
    /// catch-up). The true-up decays up to this much of the unused charge
    /// from [`ChargeRecord::charged_at`].
    pub last_tranche: CostUnits,
    /// The charge timestamp in force before the most recent charge: equal to
    /// [`ChargeRecord::charged_at`] at placement, then the previous charge's
    /// timestamp after each renewal. The true-up decays any unused charge
    /// beyond [`last_tranche`](Self::last_tranche) from here — the case of an
    /// attempt that exited just before a renewal whose exit report arrived
    /// after it.
    pub prior_charged_at: Timestamp,
}

/// How many intervals of `interval_s` seconds should have been paid for once
/// an attempt has been running for `elapsed`: every interval already begun,
/// including the one now in progress — `⌊elapsed / interval⌋ + 1`, saturating
/// at `u32::MAX` (ADR 0046).
///
/// A negative `elapsed` (clocks regress across a leader change) or a zero
/// interval is "nothing due" and returns 0, which can never exceed an
/// attempt's paid count.
pub fn intervals_due(elapsed: Duration, interval_s: u64) -> u32 {
    if interval_s == 0 || elapsed.as_micros() < 0 {
        return 0;
    }
    let elapsed_s = elapsed.as_micros() as u64 / 1_000_000;
    u32::try_from((elapsed_s / interval_s).saturating_add(1)).unwrap_or(u32::MAX)
}

/// A true-up adjustment, applied to every ancestor via [`UsageState::settle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrueUp {
    /// The unused portion of the charge, already decayed from charge time to
    /// resolution time (it has been sitting in the accumulator that long).
    Refund(CostUnits),
    /// Consumption beyond the charge (post-`max_runtime` kill grace), charged
    /// fresh at resolution time.
    Surcharge(CostUnits),
}

/// What an attempt's charge settled to at terminal resolution: the actual
/// cost it was priced at and the [`TrueUp`] that closed the gap. Recorded on
/// the attempt beside its charge so the job's cost story (ADR 0005/0029) is
/// answerable from state after the true-up has been folded into entity usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settlement {
    /// `rate × ceil-seconds(actual runtime) × multiplier`; zero for an
    /// attempt that never reached `Running`.
    pub actual_cost: CostUnits,
    pub true_up: TrueUp,
}

/// True up a placement charge against the attempt's actual cost at terminal
/// resolution (ADR 0013's `Finalizing` funnel).
///
/// `actual_cost` uses the same weights, multiplier, and ceil-seconds rounding
/// as the charge; an attempt that never reached `Running` — including
/// `Revoked`, which is only legal while accruing — has actual cost zero and
/// gets the full (decayed) charge back, which is what makes revocation
/// requeue free without a special case.
///
/// `retain` says whether the charge record's refund fraction applies
/// (ADR 0029): true only for a job-attributable outcome of an attempt that
/// ran. With `retain == false`, or a recorded fraction of
/// [`FULL_REFUND_MILLI`], the refund is the entire unused charge and the
/// result is bit-identical to the pre-ADR 0029 arithmetic.
///
/// An interval-charged record (ADR 0046) splits the refund by when each part
/// was charged: up to [`ChargeInterval::last_tranche`] of it decays from
/// [`ChargeRecord::charged_at`], the remainder from
/// [`ChargeInterval::prior_charged_at`]. That remainder is non-zero when an
/// attempt exited before a renewal but its exit report applied after it, so
/// the unused charge reaches back into the previous tranche. The split is
/// exact whenever the report delay does not reach back beyond the previous
/// charge; any portion older than that still decays from `prior_charged_at`,
/// a bounded over-refund (it has decayed for less time than it really sat in
/// the accumulator) that only a report delay spanning several renewals can
/// produce. Exactness there would mean keeping every tranche's timestamp, an
/// unbounded record for a long-running job.
pub fn true_up(
    charge: &ChargeRecord,
    actual_cost: CostUnits,
    resolved_at: Timestamp,
    policy: &DecayPolicy,
    retain: bool,
) -> TrueUp {
    if actual_cost <= charge.amount {
        let unused = charge.amount.saturating_sub(actual_cost);
        let f = if retain {
            charge.refund_fraction_milli.min(FULL_REFUND_MILLI)
        } else {
            FULL_REFUND_MILLI
        };
        // Product ≤ u64::MAX × 1000 fits u128; the quotient fits u64.
        let refundable = CostUnits((unused.0 as u128 * f as u128 / 1000) as u64);
        let refund = match charge.interval {
            None => policy.decay_between(refundable, charge.charged_at, resolved_at),
            Some(interval) => {
                let recent = refundable.min(interval.last_tranche);
                let older = refundable.saturating_sub(recent);
                policy
                    .decay_between(recent, charge.charged_at, resolved_at)
                    .saturating_add(policy.decay_between(
                        older,
                        interval.prior_charged_at,
                        resolved_at,
                    ))
            }
        };
        TrueUp::Refund(refund)
    } else {
        TrueUp::Surcharge(actual_cost.saturating_sub(charge.amount))
    }
}

/// Default penalty exponent: 2000 milli = quadratic (ADR 0019).
pub const DEFAULT_PENALTY_EXPONENT_MILLI: u32 = 2000;

/// The smallest quota an entity may be configured with: one µCU. A zero
/// quota would make any usage an infinite ratio, and so an infinite penalty
/// for the entity and every descendant (ADR 0047). Apply refuses anything
/// lower.
pub const MIN_QUOTA: CostUnits = CostUnits(1);

/// The ceiling on a penalty factor, and on a path's penalty product
/// (ADR 0047). Far above any penalty that changes a real scheduling decision
/// (the default quadratic exponent reaches it only at 1000× over quota), it
/// exists so the penalty, and the score it divides, is always finite: no
/// configuration or usage can make an entity's work score exactly zero, and
/// aging survives every penalty.
pub const MAX_PENALTY: f64 = 1e6;

/// How far over its soft quota an entity is, as a ratio (derived state — the
/// one place floats are allowed; never serialize the result).
///
/// The quota is a *stock* in µCU (the decayed-usage level that counts as "at
/// quota"; config tooling converts human rates via `rate × half_life / ln 2`).
/// Apply refuses a zero quota ([`MIN_QUOTA`]), so replicated state never
/// reaches the zero branch; it stays total for a hand-built entity, where a
/// zero quota with nonzero usage is infinitely over and zero over zero is not
/// over at all. [`penalty`] caps either at [`MAX_PENALTY`].
pub fn over_quota_ratio(usage: CostUnits, quota: CostUnits) -> f64 {
    if quota.is_zero() {
        if usage.is_zero() {
            0.0
        } else {
            f64::INFINITY
        }
    } else {
        usage.0 as f64 / quota.0 as f64
    }
}

/// Penalty factor for an over-quota entity applied to descendants' scores.
///
/// Returns 1 within quota, or `x^p` above it (with `p = exponent_milli / 1000`).
/// Default quadratic (2000 milli): superlinear so sustained overuse can't be
/// linearly bought with priority multipliers; polynomial so "at 3× quota ⇒ 9×
/// deprioritized" stays human-checkable. Continuous and monotone at x = 1,
/// and capped at [`MAX_PENALTY`], so it is always finite.
pub fn penalty(over_quota_ratio: f64, exponent_milli: u32) -> f64 {
    if over_quota_ratio <= 1.0 {
        1.0
    } else {
        over_quota_ratio
            .powf(exponent_milli as f64 / 1000.0)
            .min(MAX_PENALTY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::ByteSize;

    /// These fixtures are all near the epoch or near 2025, so the range check
    /// cannot fire.
    fn ts(micros: i64) -> Timestamp {
        Timestamp::from_micros(micros).expect("test timestamps are in range")
    }

    /// The documented reference calibration (ADR 0019): 1 core-second = 1 CU,
    /// 4 GiB·s of memory = 1 CU, 64 GiB·s of disk = 1 CU. Test/docs fixture,
    /// not a shipped default — weights are replicated policy.
    const REFERENCE_WEIGHTS: CostWeights = CostWeights {
        per_cpu_milli_second: 1000 << 32,
        per_memory_byte_second: 1_000_000,
        per_disk_byte_second: 62_500,
    };

    #[test]
    fn default_policy_validates() {
        DecayPolicy::DEFAULT.validate().unwrap();
    }

    #[test]
    fn policy_validation_rejects_bad_configs() {
        let bad_tick = DecayPolicy {
            tick: Duration::ZERO,
            ..DecayPolicy::DEFAULT
        };
        assert_eq!(
            bad_tick.validate(),
            Err(PolicyError::NonPositiveTick(Duration::ZERO))
        );
        let too_slow = DecayPolicy {
            decay_per_tick: DecayPolicy::MAX_DECAY_PER_TICK + 1,
            ..DecayPolicy::DEFAULT
        };
        assert_eq!(
            too_slow.validate(),
            Err(PolicyError::DecayTooSlow(
                DecayPolicy::MAX_DECAY_PER_TICK + 1
            ))
        );
    }

    /// Golden decay vectors, frozen from the algorithm's exact output. These
    /// are the cross-platform / cross-version regression net: any drift here
    /// means replicas built from different binaries would diverge.
    #[test]
    fn golden_decay_vectors() {
        let p = DecayPolicy::DEFAULT;
        let cases: &[(u64, u64, u64)] = &[
            (1_000_000_000_000, 0, 1_000_000_000_000),
            (1_000_000_000_000, 1, 999_518_763_622),
            // One half-life: exact halving to within the ~1/(1−λ) ≈ 2078 µCU
            // floor-bias bound.
            (1_000_000_000_000, 1440, 499_999_999_486),
            (1_000_000_000_000, 2880, 249_999_999_234),
            (1_000_000_000_000, 10_000, 8_119_211_669),
            (u64::MAX, 1, 18_437_866_829_417_916_985),
            (u64::MAX, 1440, 9_223_372_036_854_775_001),
            (1, 1, 0),
            (2078, 1440, 637),
            (1_000_000, 20_000, 0),
        ];
        for &(u, n, expected) in cases {
            assert_eq!(
                p.decay_ticks(CostUnits(u), n),
                CostUnits(expected),
                "decay({u}, {n})"
            );
        }
    }

    #[test]
    fn golden_cost_and_true_up() {
        // 4 cores + 16 GiB + 128 GiB disk at reference weights: rate is
        // exactly 4 + 4 + 2 = 10 CU/s.
        let requests = Resources {
            cpu_millis: 4000,
            memory: ByteSize::from_gib(16),
            disk: ByteSize::from_gib(128),
        };
        assert_eq!(resource_rate(&requests, &REFERENCE_WEIGHTS), 10_000_000);

        // One hour at 3× priority: 10 CU/s × 3600 s × 3 = 108 000 CU.
        let charged = job_cost(
            &requests,
            &REFERENCE_WEIGHTS,
            3600,
            PriorityMultiplier::from_integer(3),
        );
        assert_eq!(charged, CostUnits(108_000_000_000));

        // Ran 900 s of the declared 3600, resolved one half-life later: the
        // unused 3/4 of the charge comes back halved (decayed golden value).
        let actual = job_cost(
            &requests,
            &REFERENCE_WEIGHTS,
            900,
            PriorityMultiplier::from_integer(3),
        );
        assert_eq!(actual, CostUnits(27_000_000_000));
        let charged_at = ts(1_760_000_000_000_000);
        let record = ChargeRecord {
            amount: charged,
            charged_at,
            refund_fraction_milli: FULL_REFUND_MILLI,
            interval: None,
        };
        let adjustment = true_up(
            &record,
            actual,
            charged_at + Duration::from_days(1),
            &DecayPolicy::DEFAULT,
            false,
        );
        assert_eq!(adjustment, TrueUp::Refund(CostUnits(40_499_999_487)));
    }

    #[test]
    fn true_up_surcharges_grace_overrun() {
        let record = ChargeRecord {
            amount: CostUnits(1000),
            charged_at: ts(0),
            refund_fraction_milli: FULL_REFUND_MILLI,
            interval: None,
        };
        let adjustment = true_up(
            &record,
            CostUnits(1010),
            ts(0) + Duration::from_mins(1),
            &DecayPolicy::DEFAULT,
            true,
        );
        assert_eq!(adjustment, TrueUp::Surcharge(CostUnits(10)));
    }

    #[test]
    fn revoked_attempt_refunds_full_decayed_charge() {
        // Actual cost zero (never ran) ⇒ the whole charge comes back, decayed
        // by however long it sat — requeue is free with no special case.
        let p = DecayPolicy::DEFAULT;
        let record = ChargeRecord {
            amount: CostUnits(1_000_000_000_000),
            charged_at: ts(0),
            refund_fraction_milli: FULL_REFUND_MILLI,
            interval: None,
        };
        let resolved_at = ts(0) + Duration::from_days(1); // one half-life
        assert_eq!(
            true_up(&record, CostUnits::ZERO, resolved_at, &p, false),
            TrueUp::Refund(p.decay_between(record.amount, ts(0), resolved_at))
        );
    }

    #[test]
    fn skewed_timestamps_never_inflate_or_rewind() {
        let p = DecayPolicy::DEFAULT;
        let now = ts(1_000_000_000_000);
        let mut state = UsageState::new(now);
        state.charge(CostUnits(500_000), now, &p);
        let before = state;
        // A command stamped by a laggy new leader, hours in the past.
        state.touch(now - Duration::from_hours(2), &p);
        assert_eq!(state, before, "regressed timestamp must be a no-op");
    }

    #[test]
    fn charge_and_refund_saturate() {
        let p = DecayPolicy::DEFAULT;
        let at = ts(1_000_000_000_000);
        let mut state = UsageState::new(at);
        state.charge(CostUnits::MAX, at, &p);
        state.charge(CostUnits::MAX, at, &p);
        assert_eq!(state.usage, CostUnits::MAX);
        state.refund(CostUnits::MAX, at, &p);
        state.refund(CostUnits(1), at, &p);
        assert_eq!(state.usage, CostUnits::ZERO);
    }

    #[test]
    fn runtime_rounds_up_to_whole_seconds() {
        assert_eq!(runtime_seconds_ceil(Duration::from_micros(0)), 0);
        assert_eq!(runtime_seconds_ceil(Duration::from_micros(1)), 1);
        assert_eq!(runtime_seconds_ceil(Duration::from_micros(1_000_000)), 1);
        assert_eq!(runtime_seconds_ceil(Duration::from_micros(1_000_001)), 2);
    }

    #[test]
    fn negative_runtime_prices_as_zero_rather_than_wrapping() {
        // The hazard the signed `Duration` introduces: reinterpreting -1 µs
        // as `u64` would charge ~584 000 years of runtime.
        assert_eq!(runtime_seconds_ceil(Duration::from_micros(-1)), 0);
        assert_eq!(runtime_seconds_ceil(Duration::MIN), 0);
    }

    #[test]
    fn penalty_shape() {
        assert_eq!(penalty(0.0, DEFAULT_PENALTY_EXPONENT_MILLI), 1.0);
        assert_eq!(penalty(1.0, DEFAULT_PENALTY_EXPONENT_MILLI), 1.0);
        assert_eq!(penalty(3.0, DEFAULT_PENALTY_EXPONENT_MILLI), 9.0);
        // Capped: 1000× over is exactly the ceiling, and nothing exceeds it.
        assert_eq!(penalty(1000.0, DEFAULT_PENALTY_EXPONENT_MILLI), MAX_PENALTY);
        assert_eq!(penalty(1e9, DEFAULT_PENALTY_EXPONENT_MILLI), MAX_PENALTY);
        assert_eq!(
            penalty(f64::INFINITY, DEFAULT_PENALTY_EXPONENT_MILLI),
            MAX_PENALTY
        );
        assert_eq!(penalty(1e9, u32::MAX), MAX_PENALTY);
        // Zero quota: infinitely over unless also unused.
        assert_eq!(over_quota_ratio(CostUnits::ZERO, CostUnits::ZERO), 0.0);
        assert_eq!(
            over_quota_ratio(CostUnits(1), CostUnits::ZERO),
            f64::INFINITY
        );
    }

    #[test]
    fn tick_index_is_floor_for_negative_times() {
        let p = DecayPolicy::DEFAULT;
        assert_eq!(p.tick_index(ts(0)), 0);
        assert_eq!(p.tick_index(ts(-1)), -1);
        assert_eq!(p.tick_index(ts(-60_000_000)), -1);
        assert_eq!(p.tick_index(ts(-60_000_001)), -2);
    }

    #[test]
    fn saturating_mul_is_identity_at_one_and_composes_integers() {
        let three = PriorityMultiplier::from_integer(3);
        assert_eq!(PriorityMultiplier::ONE.saturating_mul(three), three);
        assert_eq!(three.saturating_mul(PriorityMultiplier::ONE), three);
        assert_eq!(
            PriorityMultiplier::from_integer(2).saturating_mul(three),
            PriorityMultiplier::from_integer(6)
        );
        // The default 2.0× unbounded multiplier doubles a base multiplier.
        assert_eq!(
            three.saturating_mul(DEFAULT_UNBOUNDED_RUNTIME_MULTIPLIER),
            PriorityMultiplier::from_integer(6)
        );
    }

    #[test]
    fn saturating_mul_pins_at_max_instead_of_wrapping() {
        assert_eq!(
            PriorityMultiplier(u64::MAX).saturating_mul(PriorityMultiplier::from_integer(2)),
            PriorityMultiplier(u64::MAX)
        );
    }

    #[test]
    fn retaining_true_up_floors_the_refundable_fraction() {
        // Resolved at charge time: no decay, so the refund is exactly the
        // floored refundable fraction of the unused charge.
        let record = ChargeRecord {
            amount: CostUnits(100),
            charged_at: ts(0),
            refund_fraction_milli: DEFAULT_REFUND_FRACTION_MILLI,
            interval: None,
        };
        // unused = 100, ⌊100 × 750 / 1000⌋ = 75 refunded, 25 retained.
        assert_eq!(
            true_up(&record, CostUnits::ZERO, ts(0), &DecayPolicy::DEFAULT, true),
            TrueUp::Refund(CostUnits(75))
        );
        // A fraction that does not divide evenly floors: ⌊7 × 333 / 1000⌋ = 2.
        let odd = ChargeRecord {
            amount: CostUnits(7),
            charged_at: ts(0),
            refund_fraction_milli: 333,
            interval: None,
        };
        assert_eq!(
            true_up(&odd, CostUnits::ZERO, ts(0), &DecayPolicy::DEFAULT, true),
            TrueUp::Refund(CostUnits(2))
        );
    }

    #[test]
    fn refund_fraction_clamps_at_full_and_retain_false_ignores_it() {
        // A record fraction above 1000 clamps to a full refund.
        let over = ChargeRecord {
            amount: CostUnits(100),
            charged_at: ts(0),
            refund_fraction_milli: 5000,
            interval: None,
        };
        assert_eq!(
            true_up(&over, CostUnits::ZERO, ts(0), &DecayPolicy::DEFAULT, true),
            TrueUp::Refund(CostUnits(100))
        );
        // retain = false ignores the recorded fraction entirely.
        let partial = ChargeRecord {
            amount: CostUnits(100),
            charged_at: ts(0),
            refund_fraction_milli: DEFAULT_REFUND_FRACTION_MILLI,
            interval: None,
        };
        assert_eq!(
            true_up(
                &partial,
                CostUnits::ZERO,
                ts(0),
                &DecayPolicy::DEFAULT,
                false
            ),
            TrueUp::Refund(CostUnits(100))
        );
    }

    #[test]
    fn intervals_due_counts_every_interval_begun() {
        let hour = 3600;
        // Inside the first interval, at its very start too: one is due.
        assert_eq!(intervals_due(Duration::ZERO, hour), 1);
        assert_eq!(intervals_due(Duration::from_secs(3599), hour), 1);
        // Sub-second remainders never round up into the next interval.
        assert_eq!(intervals_due(Duration::from_micros(3_599_999_999), hour), 1);
        // The boundary itself begins the next interval.
        assert_eq!(intervals_due(Duration::from_secs(3600), hour), 2);
        assert_eq!(intervals_due(Duration::from_secs(5 * 3600 + 1), hour), 6);
        // Clock regression and a degenerate interval are "nothing due".
        assert_eq!(intervals_due(Duration::from_secs(-1), hour), 0);
        assert_eq!(intervals_due(Duration::from_secs(10), 0), 0);
        // Saturates rather than wrapping.
        assert_eq!(intervals_due(Duration::from_days(365 * 1000), 1), u32::MAX);
    }

    /// An interval-charged record (ADR 0046) trues up with the existing
    /// arithmetic: the unused remainder of the cumulative amount comes back in
    /// full, decayed from the *latest* charge, not from placement.
    #[test]
    fn multi_interval_true_up_refunds_fully_from_the_last_charge() {
        let placed = ts(1_760_000_000_000_000);
        let last_renewal = placed + Duration::from_secs(3 * 1800);
        // Four 1800 s intervals at 1 CU/s, ran 6000 s: 1200 s unused.
        let record = ChargeRecord {
            amount: CostUnits(4 * 1800 * 1_000_000),
            charged_at: last_renewal,
            refund_fraction_milli: FULL_REFUND_MILLI,
            interval: Some(ChargeInterval {
                seconds: 1800,
                paid: 4,
                last_tranche: CostUnits(1800 * 1_000_000),
                prior_charged_at: placed + Duration::from_secs(2 * 1800),
            }),
        };
        let actual = CostUnits(6000 * 1_000_000);
        let resolved = placed + Duration::from_secs(6000);
        let unused = CostUnits(1200 * 1_000_000);
        let expected = DecayPolicy::DEFAULT.decay_between(unused, last_renewal, resolved);
        // Retention never shrinks it: the recorded fraction is full.
        for retain in [false, true] {
            assert_eq!(
                true_up(&record, actual, resolved, &DecayPolicy::DEFAULT, retain),
                TrueUp::Refund(expected)
            );
        }
        // Running past the paid intervals (renewal lag) surcharges the excess.
        let over = CostUnits(7300 * 1_000_000);
        assert_eq!(
            true_up(&record, over, resolved, &DecayPolicy::DEFAULT, true),
            TrueUp::Surcharge(CostUnits(100 * 1_000_000))
        );
    }

    /// An attempt that exited just before a renewal but whose exit report
    /// applied after it: the unused charge is the whole new tranche plus the
    /// tail of the previous one, and each part decays from its own charge.
    #[test]
    fn delayed_exit_report_splits_the_refund_by_tranche() {
        let placed = ts(1_760_000_000_000_000);
        let renewed = placed + Duration::from_secs(1800);
        let resolved = placed + Duration::from_secs(1810);
        let cu = |s: u64| CostUnits(s * 1_000_000);
        // 1800 s intervals at 1 CU/s; exited at 1790 s, renewal at 1800 s
        // paid the second interval, outcome reported at 1810 s.
        let record = ChargeRecord {
            amount: cu(2 * 1800),
            charged_at: renewed,
            refund_fraction_milli: FULL_REFUND_MILLI,
            interval: Some(ChargeInterval {
                seconds: 1800,
                paid: 2,
                last_tranche: cu(1800),
                prior_charged_at: placed,
            }),
        };
        let policy = DecayPolicy::DEFAULT;
        let expected = policy
            .decay_between(cu(1800), renewed, resolved)
            .saturating_add(policy.decay_between(cu(10), placed, resolved));
        assert_eq!(
            true_up(&record, cu(1790), resolved, &policy, true),
            TrueUp::Refund(expected)
        );
        // The older portion has decayed for longer than it would from the
        // renewal: the single-timestamp arithmetic over-refunded it.
        let naive = policy.decay_between(cu(1810), renewed, resolved);
        assert!(expected < naive, "{expected:?} < {naive:?}");
        // Unused within the most recent tranche alone decays only from it.
        assert_eq!(
            true_up(&record, cu(1805), resolved, &policy, true),
            TrueUp::Refund(policy.decay_between(cu(1795), renewed, resolved))
        );
    }
}

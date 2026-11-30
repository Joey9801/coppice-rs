//! Property tests for the ADR 0021 effective-score formula in ADR 0047's
//! form, `(m + w · age / H) / P` (`coppice_scheduler::score`). The formula
//! lives isolated so these properties pin its shape: monotone in priority,
//! increasing in age at finite penalty, a zero weight that never ages, the
//! penalty dividing the age credit as well as the priority term, the
//! deliberate aging crossover measured in half-lives (independent of the
//! shared penalty), and bit-determinism (ADR 0019).

use coppice_core::id::QuotaEntityId;
use coppice_core::quota::{CostUnits, DecayPolicy, PriorityMultiplier, UsageState, MAX_PENALTY};
use coppice_core::time::{Duration, Timestamp};
use coppice_scheduler::score::{age_horizon, effective_score, penalty_product};
use coppice_state::{PolicyConfig, QuotaEntity, QUOTA_TREE_DEPTH_CAP};
use proptest::prelude::*;
use std::collections::BTreeMap;

/// 2³², the Q32.32 scale.
const Q: f64 = 4_294_967_296.0;
/// The default policy's half-life horizon (~24 h).
const H: Duration = Duration::from_days(1);

fn real(m: u64) -> f64 {
    m as f64 / Q
}

/// A fixture instant, `micros` past the epoch. The generated instants below
/// stay well inside the representable range.
fn ts(micros: i64) -> Timestamp {
    Timestamp::from_micros(micros).expect("generated timestamps are in range")
}

proptest! {
    /// Strictly increasing in the multiplier at a fixed penalty and age. The
    /// multiplier gap is kept ≥ 1× and the penalty bounded so the difference
    /// stays above the `f64` ULP.
    #[test]
    fn score_strictly_increases_with_multiplier(
        base in 0u64..(1u64 << 40),
        delta in (1u64 << 32)..(1u64 << 40),
        penalty in 1.0f64..1000.0,
        age in 0i64..1_000_000_000,
        w_age in 0.1f64..10.0,
    ) {
        let now = ts(2_000_000_000_000_000);
        let submitted = now - Duration::from_micros(age);
        let lo = effective_score(PriorityMultiplier(base), penalty, submitted, now, H, w_age);
        let hi = effective_score(PriorityMultiplier(base + delta), penalty, submitted, now, H, w_age);
        prop_assert!(hi > lo, "hi {hi} !> lo {lo}");
    }

    /// Strictly increasing in age given `w_age > 0` and a finite penalty (an
    /// infinite one scores zero at every age). Ages differ by whole horizons
    /// so the numerator's increment (`w_age · gap ≥ 0.1`) clears its ULP
    /// (the numerator is at most 2¹² + 10⁴), and after the shared division
    /// the score's increment (`w_age · gap / P ≥ 1e-7` at `P < 1e6`) still
    /// clears the ULP of a score no larger than ~1.5·10⁴.
    #[test]
    fn score_strictly_increases_with_age(
        m in 0u64..(1u64 << 44),
        penalty in 1.0f64..1_000_000.0,
        w_age in 0.1f64..10.0,
        base_horizons in 0i64..1000,
        gap_horizons in 1i64..1000,
    ) {
        let now = ts(5_000_000_000_000_000);
        let younger = effective_score(PriorityMultiplier(m), penalty, now - H.saturating_mul(base_horizons), now, H, w_age);
        let older = effective_score(
            PriorityMultiplier(m),
            penalty,
            now - H.saturating_mul(base_horizons + gap_horizons),
            now,
            H,
            w_age,
        );
        prop_assert!(older > younger, "older {older} !> younger {younger}");
    }

    /// At zero age the score is exactly the priority term `m / P` — the age
    /// credit is a clean additive zero in the numerator, so composition is
    /// bit-exact.
    #[test]
    fn zero_age_score_is_exactly_the_priority_term(
        m in 0u64..u64::MAX,
        penalty in 1.0f64..1e9,
        w_age in 0.0f64..10.0,
    ) {
        let now = ts(1_000_000);
        let s = effective_score(PriorityMultiplier(m), penalty, now, now, H, w_age);
        prop_assert_eq!(s, real(m) / penalty);
    }

    /// A larger penalty product strictly lowers the score, given a positive
    /// numerator (here `m ≥ 1`).
    #[test]
    fn larger_penalty_strictly_lowers_the_score(
        m in (1u64 << 32)..(1u64 << 44),
        penalty in 1.0f64..1000.0,
        extra in 0.5f64..1000.0,
        age_frac in 0i64..H.as_micros(),
    ) {
        let now = ts(7_000_000_000_000_000);
        let submitted = now - Duration::from_micros(age_frac);
        let lo_p = effective_score(PriorityMultiplier(m), penalty, submitted, now, H, 1.0);
        let hi_p = effective_score(PriorityMultiplier(m), penalty + extra, submitted, now, H, 1.0);
        prop_assert!(lo_p > hi_p, "score at P {penalty} ({lo_p}) !> at P {} ({hi_p})", penalty + extra);
    }

    /// Friday-evening: a later high-priority job outranks the morning's
    /// low-priority backlog from the same entity while the age gap stays under
    /// the head-start `(Δm / w_age) · H` — priority buys a bounded lead, then
    /// aging wins. The shared penalty divides both scores alike, so the head
    /// start is independent of `P` (ADR 0047).
    #[test]
    fn urgent_outranks_backlog_within_the_head_start(
        m_lo in (1u64 << 32)..(1u64 << 40),
        dm in (1u64 << 32)..(1u64 << 40),
        penalty in 1.0f64..100.0,
        w_age in 0.5f64..2.0,
        frac in 0.0f64..0.9,
    ) {
        let m_hi = m_lo + dm;
        let now = ts(9_000_000_000_000_000);
        // The exact head-start, then a gap strictly inside it.
        let head_start_us = (real(m_hi) - real(m_lo)) * H.as_micros() as f64 / w_age;
        let gap = Duration::from_micros((head_start_us * frac) as i64);
        let backlog = effective_score(PriorityMultiplier(m_lo), penalty, now - gap, now, H, w_age);
        let urgent = effective_score(PriorityMultiplier(m_hi), penalty, now, now, H, w_age);
        prop_assert!(urgent > backlog, "urgent {urgent} !> backlog {backlog} at gap {gap}");
    }

    /// A zero-weight class never ages (ADR 0047): its score is bit-identical
    /// to `m / P` at any age.
    #[test]
    fn zero_weight_score_is_exactly_the_priority_term(
        m in 0u64..u64::MAX,
        penalty in 1.0f64..1e9,
        submitted_us in 0i64..2_000_000_000_000_000,
        now_us in 0i64..2_000_000_000_000_000,
    ) {
        let s = effective_score(PriorityMultiplier(m), penalty, ts(submitted_us), ts(now_us), H, 0.0);
        prop_assert_eq!(s.to_bits(), (real(m) / penalty).to_bits());
    }

    /// The penalty divides the age credit too (ADR 0047): of two jobs with
    /// equal multiplier, age and weight, the one with the larger penalty
    /// scores strictly lower — even at a zero multiplier, where the whole
    /// numerator is age credit.
    #[test]
    fn larger_penalty_strictly_lowers_the_age_credit(
        m in 0u64..(1u64 << 44),
        penalty in 1.0f64..1_000_000.0,
        extra in 0.5f64..1_000_000.0,
        w_age in 0.1f64..10.0,
        age_horizons in 1i64..1000,
    ) {
        let now = ts(5_000_000_000_000_000);
        let submitted = now - H.saturating_mul(age_horizons);
        let lo_p = effective_score(PriorityMultiplier(m), penalty, submitted, now, H, w_age);
        let hi_p = effective_score(PriorityMultiplier(m), penalty + extra, submitted, now, H, w_age);
        prop_assert!(lo_p > hi_p, "score at P {penalty} ({lo_p}) !> at P {} ({hi_p})", penalty + extra);
    }

    /// Bit-determinism: identical inputs yield bit-identical scores.
    #[test]
    fn score_is_bit_deterministic(
        m in 0u64..u64::MAX,
        penalty in 1.0f64..1e12,
        submitted_us in 0i64..2_000_000_000_000_000,
        now_us in 0i64..2_000_000_000_000_000,
        w_age in 0.0f64..10.0,
    ) {
        let (submitted, now) = (ts(submitted_us), ts(now_us));
        let a = effective_score(PriorityMultiplier(m), penalty, submitted, now, H, w_age);
        let b = effective_score(PriorityMultiplier(m), penalty, submitted, now, H, w_age);
        prop_assert_eq!(a.to_bits(), b.to_bits());
    }

    /// The penalty product is ≥ 1, bit-deterministic, and nondecreasing as an
    /// entity's usage rises (more over-quota ⇒ heavier penalty, ADR 0005).
    #[test]
    fn penalty_product_is_monotone_and_deterministic(
        quota in 1u64..1_000_000_000,
        usage_lo in 0u64..2_000_000_000,
        extra in 0u64..2_000_000_000,
    ) {
        let policy = PolicyConfig::default();
        let leaf = QuotaEntityId(uuid::Uuid::from_u128(1));
        let mut entities: BTreeMap<QuotaEntityId, QuotaEntity> = BTreeMap::new();
        let entity = |usage: u64| QuotaEntity {
            parent: None,
            name: String::new(),
            quota: CostUnits(quota),
            usage: UsageState { usage: CostUnits(usage), last_update: ts(0) },
            created_at: ts(0),
            updated_at: ts(0),
            preemptible: true,
        };
        entities.insert(leaf, entity(usage_lo));
        let lo = penalty_product(&entities, leaf, &policy, ts(0));
        let lo_again = penalty_product(&entities, leaf, &policy, ts(0));
        prop_assert_eq!(lo.to_bits(), lo_again.to_bits());
        prop_assert!(lo >= 1.0);
        entities.insert(leaf, entity(usage_lo.saturating_add(extra)));
        let hi = penalty_product(&entities, leaf, &policy, ts(0));
        prop_assert!(hi >= lo, "penalty must not fall as usage rises: {hi} < {lo}");
        prop_assert!(hi <= MAX_PENALTY);
    }
}

// The horizon derivation is a total function of the replicated decay policy;
// it is always positive so the age term never divides by zero.
proptest! {
    #[test]
    fn horizon_is_always_positive(
        tick_us in 1i64..3_600_000_000,
        decay_per_tick in 0u64..=DecayPolicy::MAX_DECAY_PER_TICK,
    ) {
        let decay = DecayPolicy { tick: Duration::from_micros(tick_us), decay_per_tick };
        prop_assert!(age_horizon(&decay).is_positive());
    }
}

/// A leaf whose parent chain exceeds the depth cap is walked at most
/// `QUOTA_TREE_DEPTH_CAP` hops, exactly as apply charges — the product stays
/// finite and bounded rather than looping.
#[test]
fn penalty_product_is_depth_capped() {
    let policy = PolicyConfig::default();
    let mut entities: BTreeMap<QuotaEntityId, QuotaEntity> = BTreeMap::new();
    let depth = (QUOTA_TREE_DEPTH_CAP as u128) * 4;
    for i in 0..depth {
        let id = QuotaEntityId(uuid::Uuid::from_u128(i + 1));
        let parent = if i == 0 {
            None
        } else {
            Some(QuotaEntityId(uuid::Uuid::from_u128(i)))
        };
        // Every level is 9/8 over quota (penalty 81/64 at the default
        // exponent): small enough that 32 levels stay under the penalty
        // cap, large enough that the full chain would hit it.
        entities.insert(
            id,
            QuotaEntity {
                parent,
                name: String::new(),
                quota: CostUnits(8_000_000),
                usage: UsageState {
                    usage: CostUnits(9_000_000),
                    last_update: ts(0),
                },
                created_at: ts(0),
                updated_at: ts(0),
                preemptible: true,
            },
        );
    }
    let leaf = QuotaEntityId(uuid::Uuid::from_u128(depth));
    let product = penalty_product(&entities, leaf, &policy, ts(0));
    // Depth-capped at 32 hops ⇒ (81/64)^32 ≈ 1.9e3, well under the penalty
    // cap the full chain would have reached.
    let expected = (81.0_f64 / 64.0).powi(QUOTA_TREE_DEPTH_CAP as i32);
    assert!(expected < MAX_PENALTY);
    assert!(
        ((product - expected) / expected).abs() < 1e-12,
        "expected {expected}, got {product}"
    );
}

//! Strongly-typed identifiers.
//!
//! Every entity in the system carries a distinct id type so that, for example,
//! a [`JobId`] can never be passed where a [`NodeId`] is expected. Ids that
//! appear on the agent protocol (job, allocation, attempt) exist so retries are
//! safe; see `docs/protocols/agent-coordinator.md`.
//!
//! Serialized ids are self-describing: every textual form — `Display`, serde,
//! and the protobuf wire encoding — is `<prefix>-<uuid>`, e.g.
//! `job-1683852a-993f-4497-a48b-6527b458fbd1`, so an id seen in a log line,
//! JSON payload, or captured RPC can never be mistaken for another entity's
//! (ADR 0024).

use uuid::Uuid;

use crate::time::{Duration, Timestamp};

/// A textual id failed to parse as `<prefix>-<uuid>`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {expected} id {input:?}: expected `{prefix}-<uuid>`")]
pub struct ParseIdError {
    /// The id type that was expected (e.g. `JobId`).
    pub expected: &'static str,
    /// The required prefix (e.g. `job`).
    pub prefix: &'static str,
    /// The offending input, truncated for display safety.
    pub input: String,
}

macro_rules! typed_id {
    ($(#[$meta:meta])* $name:ident, $prefix:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub Uuid);

        impl $name {
            /// The type tag every serialized form of this id carries.
            pub const PREFIX: &'static str = $prefix;

            /// Generate a fresh identifier.
            ///
            /// UUIDv7: the millisecond-timestamp prefix makes fresh ids sort
            /// to the right edge of the id-keyed btrees (ADR 0024). Nothing
            /// may *rely* on that ordering — uniqueness rests on the random
            /// tail alone.
            ///
            /// Deliberately no `Default`: a defaulted id is always a bug, and
            /// `..Default::default()` struct updates must not mint one silently.
            #[allow(clippy::new_without_default)]
            pub fn new() -> Self {
                Self(Uuid::now_v7())
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}-{}", $prefix, self.0)
            }
        }

        impl std::str::FromStr for $name {
            type Err = ParseIdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let err = || ParseIdError {
                    expected: stringify!($name),
                    prefix: $prefix,
                    input: s.chars().take(64).collect(),
                };
                let rest = s.strip_prefix(concat!($prefix, "-")).ok_or_else(err)?;
                let uuid = Uuid::try_parse(rest).map_err(|_| err())?;
                Ok(Self(uuid))
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
                s.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

typed_id!(
    /// Identifies a submitted job across its whole lifecycle.
    JobId,
    "job"
);
/// How far a fresh job id's UUIDv7 timestamp may run *ahead* of the
/// submission's `submitted_at` (ADR 0026 as amended). Tight: a future
/// timestamp sorts its job above every honestly minted one in the
/// newest-first job list, for as long as it stays in state.
pub const JOB_ID_MAX_AHEAD: Duration = Duration::from_mins(5);

/// How far a fresh job id's UUIDv7 timestamp may lag *behind* the
/// submission's `submitted_at` (ADR 0026 as amended). Generous: the id is
/// the idempotency key, so a client may legitimately keep retrying one
/// submission for hours before a request gets through. An old id only sorts
/// its own job lower, which harms nobody else.
pub const JOB_ID_MAX_AGE: Duration = Duration::from_hours(24);

/// A client-minted job id that is not admissible for a fresh submission.
///
/// Rendered into `RejectionReason::InvalidJobId` at apply and into an
/// `INVALID_ARGUMENT` at the API edge.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JobIdError {
    #[error("job id {id} is not an RFC 9562 UUIDv7; mint job ids as `job-<uuidv7>`")]
    NotV7 { id: JobId },
    #[error(
        "job id {id} was minted {ahead_s}s in the future relative to the server clock \
         (at most {max_s}s allowed); check the client's clock"
    )]
    TooFarAhead { id: JobId, ahead_s: i64, max_s: i64 },
    #[error(
        "job id {id} was minted {age_s}s ago (at most {max_s}s allowed for a new \
         submission); mint a fresh id"
    )]
    TooOld { id: JobId, age_s: i64, max_s: i64 },
}

impl JobId {
    /// Whether this id is an RFC 9562 UUIDv7 (RFC variant, version 7) —
    /// the form ADR 0026 requires clients to mint.
    pub fn check_version(&self) -> Result<(), JobIdError> {
        if self.0.get_variant() == uuid::Variant::RFC4122
            && self.0.get_version() == Some(uuid::Version::SortRand)
        {
            Ok(())
        } else {
            Err(JobIdError::NotV7 { id: *self })
        }
    }

    /// The instant embedded in a UUIDv7 id (millisecond precision), or
    /// `None` for any other UUID version.
    pub fn minted_at(&self) -> Option<Timestamp> {
        self.check_version().ok()?;
        let b = self.0.as_bytes();
        let millis = b[..6]
            .iter()
            .fold(0_i64, |acc, &x| (acc << 8) | i64::from(x));
        Timestamp::from_micros(millis.checked_mul(1_000)?)
    }

    /// Whether this id is admissible for a **fresh** submission stamped
    /// `submitted_at`: a UUIDv7 whose timestamp lies within
    /// [`JOB_ID_MAX_AGE`] before and [`JOB_ID_MAX_AHEAD`] after it.
    ///
    /// Deterministic in its inputs, so apply can enforce it against the
    /// command's own `submitted_at`. A retry of an already-committed
    /// submission is never subject to it (ADR 0026: the retry is resolved by
    /// identity, however old its id).
    pub fn check_fresh(&self, submitted_at: Timestamp) -> Result<(), JobIdError> {
        let minted = self.minted_at().ok_or(JobIdError::NotV7 { id: *self })?;
        let delta_us = minted.as_micros().saturating_sub(submitted_at.as_micros());
        if delta_us > JOB_ID_MAX_AHEAD.as_micros() {
            return Err(JobIdError::TooFarAhead {
                id: *self,
                ahead_s: delta_us / 1_000_000,
                max_s: JOB_ID_MAX_AHEAD.as_secs(),
            });
        }
        if -delta_us > JOB_ID_MAX_AGE.as_micros() {
            return Err(JobIdError::TooOld {
                id: *self,
                age_s: -delta_us / 1_000_000,
                max_s: JOB_ID_MAX_AGE.as_secs(),
            });
        }
        Ok(())
    }

    /// A deterministic UUIDv7 job id minted at `at`, with `tail` in the low
    /// bits of its random field — for fixtures and synthetic corpora that
    /// need valid, reproducible ids. Ids from one `at` sort by `tail`.
    pub fn v7_at(at: Timestamp, tail: u64) -> JobId {
        let millis = u64::try_from(at.as_micros().div_euclid(1_000)).unwrap_or(0);
        let mut random = [0_u8; 10];
        random[2..].copy_from_slice(&tail.to_be_bytes());
        JobId(uuid::Builder::from_unix_timestamp_millis(millis, &random).into_uuid())
    }
}

typed_id!(
    /// Identifies a compute node registered with the coordinator.
    NodeId,
    "node"
);
typed_id!(
    /// Identifies a single placement of a job onto a node.
    AllocationId,
    "alloc"
);
typed_id!(
    /// Identifies one execution attempt of a job (retries produce new attempts).
    AttemptId,
    "attempt"
);
typed_id!(
    /// Identifies a placement group whose attempts share the `Ready` barrier
    /// (gang scheduling). v1 groups are singletons: one job, one group.
    GroupId,
    "group"
);
typed_id!(
    /// Identifies a node in the quota-entity tree (ADR 0005). Levels carry no
    /// built-in meaning; every job is submitted under exactly one leaf.
    QuotaEntityId,
    "quota"
);
typed_id!(
    /// Identifies a coordinator cluster as a whole. Stamped into every raft
    /// transport/admin RPC (as raw bytes at that layer) so replicas from
    /// different clusters can never join each other.
    ClusterId,
    "cluster"
);
typed_id!(
    /// Identifies one coordinator *installation*: a cluster-minted opaque
    /// machine identity carried in the coordinator leaf's subject and bound
    /// to at most one raft node id, ever (ADR 0037 §7). Persisted in the
    /// installation's data directory; fresh persistent state mints a fresh
    /// identity.
    MachineId,
    "machine"
);
typed_id!(
    /// Identifies an enrollment token (ADR 0037 §5). Names the replicated
    /// salted-hash record for list/revoke; never derivable from the secret.
    EnrollTokenId,
    "token"
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_and_parse_round_trip() {
        let id = JobId::new();
        let text = id.to_string();
        assert!(text.starts_with("job-"), "{text}");
        assert_eq!(text.parse::<JobId>().unwrap(), id);
    }

    #[test]
    fn wrong_prefix_is_rejected() {
        let id = JobId::new();
        let text = id.to_string();
        // The same uuid under a different type tag must not parse.
        assert!(text.parse::<NodeId>().is_err());
        // And a bare uuid without any tag must not parse either.
        assert!(id.0.to_string().parse::<JobId>().is_err());
    }

    fn at(micros: i64) -> Timestamp {
        Timestamp::from_micros(micros).unwrap()
    }

    #[test]
    fn freshly_minted_ids_are_v7_and_fresh() {
        let id = JobId::new();
        assert_eq!(id.check_version(), Ok(()));
        assert_eq!(id.check_fresh(Timestamp::now()), Ok(()));
    }

    #[test]
    fn non_v7_ids_are_rejected() {
        let v4 = JobId(Uuid::new_v4());
        assert!(matches!(v4.check_version(), Err(JobIdError::NotV7 { .. })));
        assert!(matches!(
            v4.check_fresh(Timestamp::now()),
            Err(JobIdError::NotV7 { .. })
        ));
        for raw in [Uuid::nil(), Uuid::max(), Uuid::from_u128(1)] {
            assert!(JobId(raw).check_version().is_err(), "{raw}");
            assert_eq!(JobId(raw).minted_at(), None);
        }
    }

    #[test]
    fn v7_at_round_trips_its_millisecond_and_orders_by_tail() {
        let t = at(1_760_000_000_123_456);
        let (a, b) = (JobId::v7_at(t, 1), JobId::v7_at(t, 2));
        assert_eq!(a.check_version(), Ok(()));
        assert_eq!(a.minted_at(), Some(at(1_760_000_000_123_000)));
        assert!(a < b);
        assert_ne!(a, b);
    }

    #[test]
    fn the_freshness_window_is_asymmetric() {
        let base = 1_760_000_000_000_000;
        let id = JobId::v7_at(at(base), 0);
        // Submitted later than minted: old id, allowed up to the max age.
        let max_age = JOB_ID_MAX_AGE.as_micros();
        assert_eq!(id.check_fresh(at(base + max_age)), Ok(()));
        assert!(matches!(
            id.check_fresh(at(base + max_age + 1_000)),
            Err(JobIdError::TooOld { .. })
        ));
        // Submitted earlier than minted: a future id, allowed only briefly.
        let max_ahead = JOB_ID_MAX_AHEAD.as_micros();
        assert_eq!(id.check_fresh(at(base - max_ahead)), Ok(()));
        assert!(matches!(
            id.check_fresh(at(base - max_ahead - 1_000)),
            Err(JobIdError::TooFarAhead { .. })
        ));
    }

    #[test]
    fn serde_uses_the_typed_string_form() {
        let id = AllocationId::new();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"alloc-{}\"", id.0));
        let back: AllocationId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
    }
}

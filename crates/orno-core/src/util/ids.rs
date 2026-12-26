//! Identifier and random-token helpers backed by ULID.

/// Generate a fresh run identifier in the form `run_<ULID>`.
///
/// The `run_` prefix makes the id self-describing in logs, replay
/// filenames, and grep output; the ULID payload is 26 Crockford
/// base32 characters whose first 48 bits are ms-since-epoch, so
/// lexicographic sort is chronological sort. That matches what the
/// record/replay infrastructure needs as a primary key without the
/// human-hostility of raw nanosecond timestamps.
///
/// Embedders that want to pin a specific id (tests, replay drivers)
/// skip this helper and pass their own string to `ScriptRunner::run`.
#[must_use]
pub fn new_run_id() -> String {
    format!("run_{}", ulid::Ulid::generate())
}

/// Low 64 random bits from a fresh ULID, used as retry jitter.
pub(crate) fn random_u64() -> u64 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low 64 random bits are the intended jitter source"
    )]
    {
        ulid::Ulid::generate().random() as u64
    }
}

/// Unique sibling temp filename for atomic file staging.
#[cfg(unix)]
pub(crate) fn temp_file_name() -> String {
    format!(".orno-{}", ulid::Ulid::generate())
}

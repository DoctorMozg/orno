//! Bounded `OAuth` bearer registration and lease-tracked egress matching.

use std::sync::{Arc, PoisonError};

use super::Redactor;
use super::patterns::{Pattern, Patterns, add_patterns, expand_encodings};
use super::snapshot::ReadMatcher;

pub(super) const MAX_OAUTH_REGISTRATIONS: usize = 64;
const MAX_OAUTH_TOKEN_BYTES: usize = 16 * 1024;

#[derive(Default)]
pub(super) struct OAuthRegistry {
    entries: Vec<OAuthPatterns>,
    history: Arc<()>,
}

struct OAuthPatterns {
    bearer: String,
    // Permanently covered bearers join the egress matcher without taking a slot.
    lease: Option<std::sync::Weak<()>>,
    values: Vec<String>,
}

impl OAuthRegistry {
    fn reuse(&mut self, bearer: &str) -> Option<Arc<()>> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.bearer == bearer)?;
        let Some(registered) = &mut entry.lease else {
            return Some(Arc::new(()));
        };
        if let Some(lease) = registered.upgrade() {
            return Some(lease);
        }
        let lease = Arc::new(());
        *registered = Arc::downgrade(&lease);
        Some(lease)
    }

    fn slot_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| entry.lease.is_some())
            .count()
    }

    fn contains_pattern(&self, value: &str) -> bool {
        self.entries.iter().any(|entry| {
            entry
                .values
                .binary_search_by(|pattern| pattern.as_str().cmp(value))
                .is_ok()
        })
    }

    fn make_room(&mut self, values: &mut Vec<Pattern>) -> Option<()> {
        if self.slot_count() < MAX_OAUTH_REGISTRATIONS {
            return Some(());
        }
        // An open history can contain bytes from a credential whose lease has ended.
        if Arc::strong_count(&self.history) > 1 {
            return None;
        }
        self.entries.retain(|entry| {
            entry
                .lease
                .as_ref()
                .is_none_or(|lease| lease.strong_count() != 0)
        });
        if self.slot_count() == MAX_OAUTH_REGISTRATIONS {
            return None;
        }
        values.retain(|pattern| pattern.permanent || self.contains_pattern(&pattern.value));
        Some(())
    }
}

impl Redactor {
    #[cfg(test)]
    pub(super) fn register_oauth(&self, secret: &str) -> Option<Arc<()>> {
        self.register_oauth_locked(
            secret,
            &mut self
                .patterns
                .write()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    pub(crate) async fn register_oauth_bounded(&self, secret: &str) -> Option<Arc<()>> {
        loop {
            let mut guard = match self.patterns.try_write() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                },
            };
            return self.register_oauth_locked(secret, &mut guard);
        }
    }

    fn register_oauth_locked(&self, secret: &str, guard: &mut Arc<Patterns>) -> Option<Arc<()>> {
        if secret.is_empty() || secret.len() > MAX_OAUTH_TOKEN_BYTES {
            return None;
        }

        let mut oauth = self.oauth.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(lease) = oauth.reuse(secret) {
            return Some(lease);
        }

        let expanded = expand_encodings(&[secret]);
        let permanent = expanded.iter().all(|value| {
            guard
                .values
                .binary_search_by(|pattern| pattern.value.cmp(value))
                .is_ok_and(|index| guard.values[index].permanent)
        });
        let mut values = guard.values.clone();
        if !permanent {
            oauth.make_room(&mut values)?;
        }

        let lease = Arc::new(());
        let generation = guard.generation + 1;
        add_patterns(&mut values, expanded.clone(), generation, false);
        oauth.entries.push(OAuthPatterns {
            bearer: secret.to_owned(),
            lease: (!permanent).then(|| Arc::downgrade(&lease)),
            values: expanded,
        });
        let egress = values
            .iter()
            .filter(|pattern| oauth.contains_pattern(&pattern.value))
            .cloned()
            .collect();
        let egress = Patterns::compile(egress, generation);
        *guard = Arc::new(Patterns::compile(values, generation));
        *self
            .oauth_egress
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(egress);
        Some(lease)
    }

    pub(crate) fn protect_oauth_history(&self) -> Arc<()> {
        Arc::clone(
            &self
                .oauth
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .history,
        )
    }

    pub(crate) fn oauth_matcher(&self) -> ReadMatcher {
        ReadMatcher::new(Arc::clone(
            &self
                .oauth_egress
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        ))
    }
}

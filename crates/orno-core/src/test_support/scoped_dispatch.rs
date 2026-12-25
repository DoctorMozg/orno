//! Log capture for one thread or future while other tests log at the same time.
//! Integration tests include this file by path.

use std::sync::OnceLock;

use tracing::{Dispatch, Subscriber};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

/// Registers a permanent `OFF` subscriber, then a dispatcher for `subscriber`.
pub(crate) fn scoped_dispatch(subscriber: impl Subscriber + Send + Sync + 'static) -> Dispatch {
    // `tracing` caches whether a log line is wanted. With a second dispatcher registered first, a
    // thread without a subscriber can't cache "never" for all. `OFF` keeps it from enabling lines.
    static SECOND: OnceLock<Dispatch> = OnceLock::new();
    SECOND.get_or_init(|| Dispatch::new(tracing_subscriber::registry().with(LevelFilter::OFF)));
    Dispatch::new(subscriber)
}

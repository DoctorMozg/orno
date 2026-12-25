//! Shared runtime control primitives (hierarchical budgets and cancellation signals).

pub mod budget;
mod cancel;

pub use budget::BudgetScope;
pub use cancel::{CancelHandle, CancelSignal, cancel_pair};
pub(crate) use cancel::{answer_unless_cancelled, unless_cancelled};

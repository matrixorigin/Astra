//! Platform boundary for managed Edge processes.
//!
//! Unix keeps the existing supervised-background implementation. Other
//! platforms retain the foreground Edge protocol while explicitly rejecting
//! lifecycle operations that would otherwise silently run in the foreground.

#[cfg(not(unix))]
mod non_unix;
#[cfg(unix)]
mod unix;

#[cfg(not(unix))]
pub use non_unix::*;
#[cfg(unix)]
pub use unix::*;

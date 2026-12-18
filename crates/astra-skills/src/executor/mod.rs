//! Isolated skills execute through the Server's sub-run provider.
//! The shared turn implementation renders inline instructions.

pub mod isolated;
pub use isolated::{IsolatedSkillExecutor, SkillSubRunExecutor, SubRunResult};

//! Plan-mode UI helpers extracted from `event_loop.rs`.
//!
//! Handles plan-mode transition notices, explicit `/plan [goal]` parsing,
//! and UI snapshotting when entering/exiting plan mode.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlanModeUiSnapshot {
    pub(crate) active: bool,
    pub(crate) goal: String,
}

pub(crate) fn capture_plan_mode_ui_snapshot(
    state: &crate::cli::session::session_state::SessionState,
) -> PlanModeUiSnapshot {
    PlanModeUiSnapshot {
        active: state.plan_mode_active(),
        goal: state
            .cloud_plan_mirror
            .as_ref()
            .map(|ps| ps.goal.trim().to_string())
            .unwrap_or_default(),
    }
}

pub(crate) fn summarize_plan_goal(goal: &str) -> String {
    let summary: String = goal.chars().take(80).collect();
    if goal.chars().count() > 80 {
        format!("{summary}...")
    } else {
        summary
    }
}

pub(crate) fn plan_transition_notice(
    before: &PlanModeUiSnapshot,
    after: &PlanModeUiSnapshot,
) -> Option<String> {
    match (before.active, after.active) {
        (false, true) => Some("Plan mode active - planning the current task. Execution begins only after you approve the plan review; use `/allow auto` to exit.".into()),
        (true, true) if before.goal != after.goal && !after.goal.is_empty() => Some(format!(
            "Plan goal set - {}. Send refinements; execution begins only after you approve the plan review. Use `/allow auto` to exit.",
            summarize_plan_goal(&after.goal)
        )),
        _ => None,
    }
}

pub(crate) fn commit_plan_transition_notice(
    chat_widget: &mut super::chat_widget::ChatWidget,
    before: &PlanModeUiSnapshot,
    state: &crate::cli::session::session_state::SessionState,
) {
    let after = capture_plan_mode_ui_snapshot(state);
    if let Some(msg) = plan_transition_notice(before, &after) {
        chat_widget.commit_system(super::history_cell::system::SystemCell::response(msg));
    }
}

/// An empty goal requests a plan for the current task and still starts a turn.
pub(crate) fn slash_plan_goal(text: &str) -> Option<&str> {
    let (root, goal) = super::slash_dispatch::resolved_slash(text);
    (root == "/plan").then_some(goal)
}

#[cfg(test)]
mod tests {
    use super::slash_plan_goal;

    #[test]
    fn inline_plan_goal_uses_the_registered_command_or_a_unique_prefix() {
        assert_eq!(slash_plan_goal("/plan ship it"), Some("ship it"));
        assert_eq!(slash_plan_goal("  /plan   ship it  "), Some("ship it"));
        assert_eq!(slash_plan_goal("/plan"), Some(""));
        assert_eq!(slash_plan_goal(" /pla "), Some(""));
        assert_eq!(slash_plan_goal("/pla\tship it"), Some("ship it"));
        assert_eq!(slash_plan_goal("//plan ship it"), None);
        assert_eq!(slash_plan_goal("plan ship it"), None);
        assert_eq!(slash_plan_goal("/planner ship it"), None);
    }
}

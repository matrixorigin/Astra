use crate::cli::cli_config::cli_args::{
    WorkContinueArgs, WorkShowArgs, WorkStartArgs, WorkSubcommand,
};
use crate::cli::exit_code::ExitCode;
use crate::cli::work_stream::{WorkContinueOutcome, observe_work_stream};
use astra_thin_client::work::WorkTaskDeclarationStateV2;
use astra_thin_client::{
    ThinClient, WorkBranchAttachRequestV1, WorkBranchControlCommandV1,
    WorkBranchControlOperationRequestV1, WorkCreateRequestV1, WorkItemDeliveryStatusV2,
    WorkItemExecutionStatusV2, WorkTaskGraphPageV2, WorkTurnRequestV1,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::io::IsTerminal;

const WORK_TASK_GRAPH_MAX_PAGES: usize = 64;

pub(crate) async fn execute_work_command(
    command: WorkSubcommand,
    token: &str,
    api: &ThinClient,
) -> Result<ExitCode, String> {
    match command {
        WorkSubcommand::Start(args) => start_work(api, token, args).await?,
        WorkSubcommand::Binding { session_id } => {
            let binding = match api.get_work_session_binding(token, &session_id).await {
                Ok(binding) => binding,
                Err(astra_thin_client::ThinClientError::Api { status, .. })
                    if status == reqwest::StatusCode::NOT_FOUND =>
                {
                    return Err(format!(
                        "No visible Work binding found for Session {session_id}. Check the server, profile and Session ID."
                    ));
                }
                Err(error) => {
                    return Err(format!(
                        "Unable to verify Work binding for Session {session_id}: {error}"
                    ));
                }
            };
            let work = astra_services::work::WorkId::parse(&binding.work_id)
                .map_err(|error| error.to_string())?;
            let branch = astra_services::work::WorkBranchId::parse(&binding.branch_id)
                .map_err(|error| error.to_string())?;
            stdout_println!(
                "Work {} · branch {} · Session {session_id}",
                work.as_str(),
                branch.as_str()
            );
        }
        WorkSubcommand::Show(args) => show_work(api, token, args).await?,
        WorkSubcommand::Continue(args) => continue_work(api, token, args).await?,
    }
    Ok(ExitCode::Success)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LocalWorkStartOptions {
    pub workspace: std::path::PathBuf,
    pub goal: String,
    pub permission_mode: String,
}

fn work_goal(args: &WorkStartArgs) -> Result<String, String> {
    let mut goal = args.goal.join(" ");
    if !args.done_when.is_empty() {
        goal.push_str("\n\nDone when:\n- ");
        goal.push_str(&args.done_when.join("\n- "));
    }
    validated_goal(goal)
}

fn validated_goal(goal: String) -> Result<String, String> {
    astra_services::work::WorkGoal::parse(goal)
        .map(|goal| goal.as_str().to_owned())
        .map_err(|error| error.to_string())
}

/// Resolve all local-only inputs before authentication or Work creation. The
/// caller enters this canonical directory and then uses the ordinary Chat
/// runtime, so local files and approvals stay on the CLI/User Runner boundary.
pub(crate) fn resolve_local_work_start(
    args: &WorkStartArgs,
) -> Result<LocalWorkStartOptions, String> {
    let requested = args
        .workspace
        .as_ref()
        .ok_or_else(|| "local Work start requires --workspace <PATH>".to_string())?;
    let workspace = requested.canonicalize().map_err(|error| {
        format!(
            "Work workspace is not accessible: {}: {error}",
            requested.display()
        )
    })?;
    if !workspace.is_dir() {
        return Err(format!(
            "Work workspace is not a directory: {}",
            workspace.display()
        ));
    }
    // Changing cwd must never move the process-owned settings or journals.
    for (name, root) in [
        (
            "ASTRA_LOCAL_STATE_ROOT",
            astra_core::local_state::local_state_root_override(),
        ),
        (
            "ASTRA_CLI_CREDENTIALS_DIR",
            std::env::var_os("ASTRA_CLI_CREDENTIALS_DIR").map(std::path::PathBuf::from),
        ),
        (
            "HOME",
            std::env::var_os("HOME").map(std::path::PathBuf::from),
        ),
    ] {
        if root.is_some_and(|dir| !dir.is_absolute()) {
            return Err(format!("{name} must be an absolute path for local Work"));
        }
    }
    let permission_mode = args.permission_mode.clone().ok_or_else(|| {
        "local Work start requires an explicit --permission-mode (see work start --help)"
            .to_string()
    })?;
    Ok(LocalWorkStartOptions {
        workspace,
        goal: work_goal(args)?,
        permission_mode,
    })
}

/// Return the durable identity before starting the cancellable binding request.
pub(crate) async fn create_work_session(
    api: &ThinClient,
    token: &str,
    name: Option<&str>,
) -> Result<String, String> {
    let request = astra_thin_client::SessionCreateRequest {
        title: Some(name.unwrap_or("Work").to_owned()),
        metadata: Some(serde_json::Map::from_iter([(
            "created_by".into(),
            json!("cli_work_start"),
        )])),
        ..Default::default()
    };
    crate::cli::slash::slash_state::create_server_session(api, token, request)
        .await
        .map_err(|error| format!("Could not create a durable Session for Work: {error}"))
}

fn confirmed_binding<'a>(receipt: &'a Value, goal: &str) -> Result<(&'a str, &'a str), String> {
    let identity = work_identity(receipt, None)?;
    if required_str(receipt, "/overview/goal/goal", "Work goal")? != goal {
        return Err("Work binding returned a different goal".into());
    }
    Ok(identity)
}

#[derive(Debug)]
pub(crate) struct BoundWork {
    work_id: String,
    branch_id: String,
}

fn recovery_command(api: &ThinClient, profile: Option<&str>) -> (String, &'static str) {
    let (cli, needs_endpoint) = crate::cli::cli_config::cli_utils::recovery_cli(api, profile);
    let notice = if needs_endpoint {
        "First set ASTRA_API_URL to the original server URL (sensitive details omitted).\n"
    } else {
        ""
    };
    (cli, notice)
}

pub(crate) fn binding_error(
    api: &ThinClient,
    profile: Option<&str>,
    session_id: &str,
    cause: &str,
) -> String {
    let (cli, notice) = recovery_command(api, profile);
    format!(
        "Start Work failed for Session {session_id}: {cause}. Binding is unconfirmed. No Chat turn was sent.\n\
         {notice}Before starting another Work, check `{cli} work binding {}`.",
        shell_words::quote(session_id)
    )
}

impl BoundWork {
    pub(crate) fn before_chat_error(
        &self,
        api: &ThinClient,
        profile: Option<&str>,
        session_id: &str,
        cause: &str,
    ) -> String {
        let (cli, notice) = recovery_command(api, profile);
        let Self { work_id, branch_id } = self;
        format!(
            "{cause}\nWork was bound to Session {session_id}. No Chat turn was sent.\n\
             {notice}Inspect with `{cli} work show {work_id} --branch {branch_id}`.\n\
             Continuing uses the Work provider (Server by default), without local --workspace or --permission-mode.\n\
             To send the full current goal, run `{cli} work continue {work_id} --branch {branch_id} --use-goal`."
        )
    }
}

pub(crate) async fn bind_work_session(
    api: &ThinClient,
    profile: Option<&str>,
    token: &str,
    session_id: &str,
    goal: &str,
) -> Result<BoundWork, String> {
    // Only an exact replay can confirm this goal. Looking up a binding by
    // session alone does not prove which request created it.
    use astra_thin_client::ThinClientError;
    let binding = WorkCreateRequestV1 {
        request_id: request_id("start"),
        goal: goal.to_owned(),
    };
    let bind = || api.post_work_session_binding(token, session_id, &binding);
    let first = bind().await;
    let uncertain = match &first {
        Ok(receipt) => confirmed_binding(receipt, goal).is_err(),
        Err(ThinClientError::Http(_) | ThinClientError::Json(_)) => true,
        Err(ThinClientError::Api { status, .. }) => {
            status.is_server_error() || status.as_u16() == 408
        }
        _ => false,
    };
    let observation = if uncertain { bind().await } else { first };
    let failure = |error: String| binding_error(api, profile, session_id, &error);
    let observation = observation.map_err(|error| failure(error.to_string()))?;
    let (work_id, branch_id) = confirmed_binding(&observation, goal).map_err(failure)?;
    eprintln!("Work {work_id} · branch {branch_id} · Session {session_id}");
    Ok(BoundWork {
        work_id: work_id.into(),
        branch_id: branch_id.into(),
    })
}

async fn start_work(api: &ThinClient, token: &str, args: WorkStartArgs) -> Result<(), String> {
    let goal = work_goal(&args)?;
    let observation = api
        .post_work(
            token,
            &WorkCreateRequestV1 {
                request_id: request_id("start"),
                goal: goal.clone(),
            },
        )
        .await
        .map_err(|error| format!("Start Work failed: {error}"))?;
    let (work_id, branch_id) = confirmed_binding(&observation, &goal)?;
    eprintln!("Work {work_id} · branch {branch_id}");
    run_work_turn(api, token, work_id, branch_id, &goal).await?;
    print_current_work(api, token, work_id, branch_id, false).await
}

async fn show_work(api: &ThinClient, token: &str, args: WorkShowArgs) -> Result<(), String> {
    let observation = load_work(api, token, &args.work_id).await?;
    let (_, branch_id) = work_identity(&observation, args.branch.as_deref())?;
    let graph = load_task_graph(api, token, &args.work_id, branch_id).await?;
    if args.json {
        stdout_println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "work": observation,
                "task_graph": graph,
            }))
            .map_err(|error| format!("Unable to encode Work output: {error}"))?
        );
    } else {
        stdout_println!("{}", render_work_snapshot(&observation, &graph)?);
    }
    Ok(())
}

async fn continue_work(
    api: &ThinClient,
    token: &str,
    args: WorkContinueArgs,
) -> Result<(), String> {
    let observation = load_work(api, token, &args.work_id).await?;
    let (branch_id, message) = if args.use_goal {
        let (_, delivery) = work_identity(&observation, None)?;
        if args
            .branch
            .as_deref()
            .is_some_and(|branch| branch != delivery)
        {
            return Err("--use-goal requires the current delivery branch. Inspect the Work before continuing.".into());
        }
        let goal = required_str(&observation, "/overview/goal/goal", "Work goal")?;
        (delivery, validated_goal(goal.to_owned())?)
    } else {
        let (_, branch) = work_identity(&observation, args.branch.as_deref())?;
        (branch, args.message.join(" "))
    };
    run_work_turn(api, token, &args.work_id, branch_id, &message).await?;
    print_current_work(api, token, &args.work_id, branch_id, false).await
}

async fn print_current_work(
    api: &ThinClient,
    token: &str,
    work_id: &str,
    branch_id: &str,
    json_output: bool,
) -> Result<(), String> {
    show_work(
        api,
        token,
        WorkShowArgs {
            work_id: work_id.to_string(),
            branch: Some(branch_id.to_string()),
            json: json_output,
        },
    )
    .await
    .map_err(|error| {
        format!("Work {work_id} turn completed, but refreshing the snapshot failed: {error}. Do not resubmit the turn.")
    })
}

async fn run_work_turn(
    api: &ThinClient,
    token: &str,
    work_id: &str,
    branch_id: &str,
    message: &str,
) -> Result<(), String> {
    let attachment = api
        .post_work_branch_attachment(
            token,
            work_id,
            branch_id,
            &WorkBranchAttachRequestV1 {
                request_id: request_id("attach"),
                client_id: None,
                surface: astra_turn_types::SessionSurfaceV1::Cli,
            },
        )
        .await
        .map_err(|error| format!("Unable to attach to Work {work_id}: {error}"))?;
    let attachment_id = required_str(&attachment, "/attachment_id", "attachment_id")?;
    let request = WorkTurnRequestV1 {
        request_id: request_id("turn"),
        attachment_id: attachment_id.to_string(),
        message: message.to_string(),
    };
    let stream = api.work_branch_turn_stream(token, work_id, branch_id, &request);
    // Pipes receive only the settled answer. A terminal can preview deltas,
    // then print just the missing suffix or label a correction explicitly.
    let mut preview = String::new();
    let mut renderer = std::io::stdout().is_terminal().then(|| {
        let width = crossterm::terminal::size().map_or(80, |(w, _)| w as usize);
        crate::cli::stream::streaming_md::StreamingMarkdown::new(width)
    });
    let reply = observe_work_stream(stream, false, |event, text| {
        if let Some(md) = &mut renderer
            && matches!(event, astra_thin_client::StreamEvent::TextDelta { .. })
            && let Some(delta) = text.get(preview.len()..)
        {
            md.push(delta);
            preview.push_str(delta);
        }
    })
    .await;
    if let Some(md) = &mut renderer {
        if let Some(rest) = reply.text.strip_prefix(&preview) {
            md.push(rest);
        } else {
            md.push("\n\n**Final answer**\n\n");
            md.push(&reply.text);
        }
        md.finish();
        eprintln!();
    } else if !reply.text.is_empty() {
        eprintln!("{}", reply.text);
    }

    let cleanup = if reply.run_id.is_some() {
        release_work_controller(api, token, work_id, branch_id, attachment_id).await
    } else {
        // The connection may have failed on either side of the controller claim.
        match api
            .delete_work_branch_attachment(token, work_id, branch_id, attachment_id)
            .await
        {
            Ok(()) => Ok(()),
            Err(astra_thin_client::ThinClientError::Api { status, .. })
                if status == reqwest::StatusCode::CONFLICT =>
            {
                release_work_controller(api, token, work_id, branch_id, attachment_id).await
            }
            Err(error) => Err(format!("Unable to detach Work attachment: {error}")),
        }
    };
    let outcome = match reply.outcome {
        WorkContinueOutcome::Completed => {
            return cleanup.map_err(|error| {
                format!("Work {work_id} turn completed, but cleanup failed: {error}. Do not resubmit the turn.")
            });
        }
        WorkContinueOutcome::Failed(reason) => format!("Work {work_id} turn failed: {reason}"),
        WorkContinueOutcome::Rejected(reason) => reason,
        WorkContinueOutcome::Cancelled => format!("Work {work_id} turn was cancelled."),
        WorkContinueOutcome::Paused => format!("Work {work_id} is paused."),
        WorkContinueOutcome::Waiting(reason) => format!("Work {work_id} is waiting: {reason}"),
        WorkContinueOutcome::Unknown(reason) => {
            format!("Work {work_id} response unconfirmed: {reason}\nCheck Work before retrying.")
        }
    };
    Err(match cleanup {
        Ok(()) => outcome,
        Err(error) => format!("{outcome} Work cleanup also failed: {error}"),
    })
}

pub(crate) async fn release_work_controller(
    api: &ThinClient,
    token: &str,
    work_id: &str,
    branch_id: &str,
    controller_attachment_id: &str,
) -> Result<(), String> {
    release_work_controller_with_client(
        api,
        token,
        work_id,
        branch_id,
        controller_attachment_id,
        None,
        astra_turn_types::SessionSurfaceV1::Cli,
    )
    .await
}

pub(crate) async fn release_work_controller_with_client(
    api: &ThinClient,
    token: &str,
    work_id: &str,
    branch_id: &str,
    controller_attachment_id: &str,
    client_id: Option<&str>,
    surface: astra_turn_types::SessionSurfaceV1,
) -> Result<(), String> {
    let observer = api
        .post_work_branch_attachment(
            token,
            work_id,
            branch_id,
            &WorkBranchAttachRequestV1 {
                request_id: request_id("release-basis"),
                client_id: client_id.map(str::to_owned),
                surface,
            },
        )
        .await
        .map_err(|error| format!("Unable to refresh Work controller basis: {error}"))?;
    let observer_attachment_id =
        required_str(&observer, "/attachment_id", "release observer attachment")?.to_string();
    let release_result = async {
        let branch_revision = required_i64(&observer, "/branch_revision", "branch revision")?;
        let writer_epoch = required_u64(
            &observer,
            "/control_basis/writer_epoch",
            "controller writer epoch",
        )?;
        let canonical_root_hash = optional_str(
            &observer,
            "/control_basis/canonical_root_hash",
            "controller root hash",
        )?;
        let operation = api
            .post_work_branch_control_operation(
                token,
                work_id,
                branch_id,
                &WorkBranchControlOperationRequestV1 {
                    request_id: request_id("release"),
                    expected_branch_revision: branch_revision,
                    expected_writer_epoch: writer_epoch,
                    expected_canonical_root_hash: canonical_root_hash.map(str::to_string),
                    command: WorkBranchControlCommandV1::ReleaseBranchControl {
                        attachment_id: controller_attachment_id.to_string(),
                    },
                },
            )
            .await
            .map_err(|error| format!("Unable to release Work controller: {error}"))?;
        let state = required_str(&operation, "/state", "control operation state")?;
        let outcome = required_str(&operation, "/outcome", "control operation outcome")?;
        if state != "succeeded" || !matches!(outcome, "released" | "already_released") {
            return Err(format!(
                "Work controller release did not succeed: {state}/{outcome}"
            ));
        }
        api.delete_work_branch_attachment(token, work_id, branch_id, controller_attachment_id)
            .await
            .map_err(|error| format!("Unable to detach released Work controller: {error}"))
    }
    .await;
    let observer_cleanup = api
        .delete_work_branch_attachment(token, work_id, branch_id, &observer_attachment_id)
        .await
        .map_err(|error| format!("Unable to detach Work release observer: {error}"));
    match (release_result, observer_cleanup) {
        (Err(release), Err(cleanup)) => Err(format!("{release}; {cleanup}")),
        (Err(release), Ok(())) => Err(release),
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Ok(()), Ok(())) => Ok(()),
    }
}

async fn load_work(api: &ThinClient, token: &str, work_id: &str) -> Result<Value, String> {
    let observation = api
        .get_work(token, work_id)
        .await
        .map_err(|error| format!("Unable to read Work {work_id}: {error}"))?;
    if required_str(&observation, "/overview/work_id", "Work identity")? != work_id {
        return Err("Work response returned a different Work".into());
    }
    Ok(observation)
}

async fn load_task_graph(
    api: &ThinClient,
    token: &str,
    work_id: &str,
    branch_id: &str,
) -> Result<WorkTaskGraphPageV2, String> {
    let mut snapshot = api
        .get_work_branch_task_graph_page(token, work_id, branch_id, None, 0, 0)
        .await
        .map_err(|error| format!("Unable to read Task Graph for Work {work_id}: {error}"))?;
    let graph_revision = snapshot.basis.graph_revision;
    let item_total = snapshot.items.total;
    let dependency_total = snapshot.dependencies.total;
    let mut items = std::mem::take(&mut snapshot.items.entries);
    let mut dependencies = std::mem::take(&mut snapshot.dependencies.entries);
    let mut next = snapshot.next_cursor.take();
    let mut seen = BTreeSet::new();
    for _ in 0..WORK_TASK_GRAPH_MAX_PAGES {
        let Some(cursor) = next else {
            break;
        };
        if cursor.graph_revision != graph_revision || !seen.insert(cursor) {
            return Err("Task Graph pagination returned a stale or repeated cursor".to_string());
        }
        let page = api
            .get_work_branch_task_graph_page(
                token,
                work_id,
                branch_id,
                Some(cursor.graph_revision),
                cursor.item_offset,
                cursor.dependency_offset,
            )
            .await
            .map_err(|error| format!("Unable to continue Task Graph read: {error}"))?;
        if page.items.total != item_total
            || page.dependencies.total != dependency_total
            || page.basis.graph_manifest_hash != snapshot.basis.graph_manifest_hash
        {
            return Err("Task Graph continuation did not match its pinned cursor".to_string());
        }
        items.extend(page.items.entries);
        dependencies.extend(page.dependencies.entries);
        next = page.next_cursor;
    }
    if next.is_some() {
        return Err(format!(
            "Task Graph exceeded the bounded {WORK_TASK_GRAPH_MAX_PAGES}-page client budget"
        ));
    }
    if items.len() != usize::from(item_total) || dependencies.len() != usize::from(dependency_total)
    {
        return Err("Task Graph pagination ended before its declared totals".to_string());
    }
    snapshot.items.entries = items;
    snapshot.dependencies.entries = dependencies;
    snapshot.next_cursor = None;
    Ok(snapshot)
}

fn work_identity<'a>(
    observation: &'a Value,
    branch_override: Option<&'a str>,
) -> Result<(&'a str, &'a str), String> {
    let work_id = required_str(observation, "/overview/work_id", "Work identity")?;
    astra_services::work::WorkId::parse(work_id).map_err(|error| error.to_string())?;
    if required_str(
        observation,
        "/overview/delivery_branch/work_id",
        "branch Work ID",
    )? != work_id
    {
        return Err("Work response returned a branch from another Work".into());
    }
    let branch_id = match branch_override {
        Some(id) => id,
        None => required_str(
            observation,
            "/overview/delivery_branch/branch_id",
            "delivery branch identity",
        )?,
    };
    astra_services::work::WorkBranchId::parse(branch_id).map_err(|error| error.to_string())?;
    Ok((work_id, branch_id))
}

fn render_work_snapshot(
    observation: &Value,
    graph: &WorkTaskGraphPageV2,
) -> Result<String, String> {
    let (work_id, delivery_branch) = work_identity(observation, None)?;
    let basis = &graph.basis;
    let delivery = required_str(
        observation,
        "/overview/delivery/status",
        "Work delivery status",
    )?;
    let items = &graph.items.entries;
    let dependencies = &graph.dependencies.entries;

    let mut lines = vec![
        format!("Work {work_id}"),
        format!("Goal: {}", basis.goal),
        format!("Delivery: {delivery} · branch {delivery_branch}"),
        format!(
            "Plan branch: {} · graph r{}",
            basis.branch_id, basis.graph_revision
        ),
        String::new(),
        "Plan".to_string(),
    ];
    for item in items {
        let (marker, state) = work_item_presentation(item);
        lines.push(format!(
            "  {marker} {}  [{} · {state}]",
            item.objective, item.item_id
        ));
        if matches!(
            item.delivery.status,
            WorkItemDeliveryStatusV2::Blocked | WorkItemDeliveryStatusV2::Failed
        ) {
            if let Some(summary) = item.delivery.summary.as_deref() {
                lines.push(format!("      {summary}"));
            }
            if !item.delivery.unavailable_capabilities.is_empty() {
                lines.push(format!(
                    "      Unavailable: {}",
                    item.delivery.unavailable_capabilities.join(", ")
                ));
            }
        }
    }
    if !dependencies.is_empty() {
        lines.push(String::new());
        lines.push("Dependencies".to_string());
        for dependency in dependencies {
            lines.push(format!(
                "  {} → {}",
                dependency.predecessor_item_id, dependency.successor_item_id
            ));
        }
    }
    Ok(lines.join("\n"))
}

fn work_item_presentation(
    item: &astra_thin_client::WorkTaskGraphItemV2,
) -> (&'static str, &'static str) {
    match item.declaration_state {
        WorkTaskDeclarationStateV2::Cancelled => return ("×", "Cancelled"),
        WorkTaskDeclarationStateV2::Superseded => return ("↺", "Replaced"),
        WorkTaskDeclarationStateV2::Active => {}
    }
    match item.delivery.status {
        WorkItemDeliveryStatusV2::Blocked => return ("!", "Blocked"),
        WorkItemDeliveryStatusV2::Failed => return ("!", "Failed"),
        WorkItemDeliveryStatusV2::Unreported | WorkItemDeliveryStatusV2::Delivered => {}
    }
    match item.execution.status {
        WorkItemExecutionStatusV2::Running | WorkItemExecutionStatusV2::Delegated => {
            ("●", "Running")
        }
        WorkItemExecutionStatusV2::Waiting => ("!", "Waiting"),
        WorkItemExecutionStatusV2::Paused => ("!", "Paused"),
        WorkItemExecutionStatusV2::Failed => ("!", "Failed"),
        WorkItemExecutionStatusV2::Cancelled => ("!", "Cancelled"),
        WorkItemExecutionStatusV2::NotStarted => ("○", "Planned"),
        WorkItemExecutionStatusV2::Completed
            if item.delivery.status == WorkItemDeliveryStatusV2::Unreported =>
        {
            ("!", "Result not reported")
        }
        WorkItemExecutionStatusV2::Completed => ("✓", "Completed"),
    }
}

fn required_str<'a>(value: &'a Value, pointer: &str, label: &str) -> Result<&'a str, String> {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("Work response is missing {label}"))
}

fn required_i64(value: &Value, pointer: &str, label: &str) -> Result<i64, String> {
    value
        .pointer(pointer)
        .and_then(Value::as_i64)
        .filter(|value| *value > 0)
        .ok_or_else(|| format!("Work response is missing {label}"))
}

fn required_u64(value: &Value, pointer: &str, label: &str) -> Result<u64, String> {
    value
        .pointer(pointer)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("Work response is missing {label}"))
}

fn optional_str<'a>(
    value: &'a Value,
    pointer: &str,
    label: &str,
) -> Result<Option<&'a str>, String> {
    match value.pointer(pointer) {
        Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.is_empty() => Ok(Some(value)),
        _ => Err(format!("Work response has an invalid {label}")),
    }
}

fn request_id(kind: &str) -> String {
    format!("cli-{kind}-{}", uuid::Uuid::new_v4())
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{
        body_partial_json, body_string_contains, header, method, path, query_param,
    };
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn observation() -> Value {
        json!({
            "overview": {
                "work_id": "work-1",
                "goal": {"goal": "Ship the feature"},
                "delivery_branch": {"work_id":"work-1","branch_id": "branch-1"},
                "delivery": {"status": "needs_verification"}
            }
        })
    }

    fn graph() -> WorkTaskGraphPageV2 {
        let page: WorkTaskGraphPageV2 = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/work_task_graph_v2.json"
        ))
        .expect("shared Task Graph fixture");
        page.validate().expect("valid shared Task Graph fixture");
        page
    }

    fn graph_continuation(graph_revision: i64) -> WorkTaskGraphPageV2 {
        let mut value = serde_json::to_value(graph()).expect("encode fixture");
        value["basis"]["graph_revision"] = json!(graph_revision);
        value["basis"]["graph_manifest_hash"] = json!(format!(
            "sha256:{}",
            if graph_revision == 1 {
                "b".repeat(64)
            } else {
                "d".repeat(64)
            }
        ));
        value["cursor"] = json!({
            "graph_revision": graph_revision,
            "item_offset": 1,
            "dependency_offset": 1
        });
        value["next_cursor"] = Value::Null;
        value["items"]["offset"] = json!(1);
        value["items"]["entries"] = json!([{
            "item_id": "task-b",
            "revision": 1,
            "kind": "task",
            "objective": "Implement task-b",
            "expected_result": "Verify task-b",
            "declaration_state": "active",
            "execution": {"status": "not_started", "terminal": false, "run": null},
            "delivery": {"status": "unreported", "summary": null, "blocker_kind": null, "unavailable_capabilities": []}
        }]);
        value["dependencies"]["offset"] = json!(1);
        value["dependencies"]["entries"] = json!([]);
        let page: WorkTaskGraphPageV2 = serde_json::from_value(value).expect("continuation");
        page.validate().expect("valid Task Graph continuation");
        page
    }

    fn complete_graph() -> WorkTaskGraphPageV2 {
        let mut page = graph();
        let continuation = graph_continuation(1);
        page.items.limit = 8;
        page.items.entries.extend(continuation.items.entries);
        page.next_cursor = None;
        page.validate().expect("valid complete Task Graph");
        page
    }

    #[test]
    fn snapshot_renders_delivery_and_blockers_without_false_completion() {
        let observation = observation();
        let graph = complete_graph();

        let rendered = render_work_snapshot(&observation, &graph).expect("snapshot");
        assert!(rendered.contains("✓ Implement task-a  [task-a · Completed]"));
        assert!(rendered.contains("task-a → task-b"));

        let mut blocked = graph;
        blocked.basis.branch_id = "branch-2".into();
        blocked.items.entries[0].delivery.status = WorkItemDeliveryStatusV2::Blocked;
        blocked.items.entries[0].delivery.summary = Some("Network access is unavailable".into());
        blocked.items.entries[0].delivery.blocker_kind =
            Some(astra_thin_client::WorkItemDeliveryBlockerKindV2::CapabilityUnavailable);
        blocked.items.entries[0].delivery.unavailable_capabilities = vec!["web_fetch".into()];
        blocked.validate().expect("coherent blocked Task");
        let rendered = render_work_snapshot(&observation, &blocked).expect("blocked snapshot");
        assert!(rendered.contains("Delivery: needs_verification · branch branch-1"));
        assert!(rendered.contains("Plan branch: branch-2 · graph r1"));
        assert!(rendered.contains("! Implement task-a  [task-a · Blocked]"));
        assert!(rendered.contains("Network access is unavailable"));
        assert!(rendered.contains("Unavailable: web_fetch"));
    }

    #[test]
    fn snapshot_fails_closed_on_incomplete_projection() {
        let error = render_work_snapshot(&json!({}), &complete_graph()).unwrap_err();
        assert!(error.contains("Work identity"));
    }

    async fn mount_work_turn_fixture(server: &MockServer, message: &str, stream_body: &str) {
        mount_work_response(
            server,
            message,
            ResponseTemplate::new(200).set_body_string(format!(
                "data: {{\"type\":\"work_turn_started\",\"schema_version\":2,\"work_id\":\"work-1\",\"branch_id\":\"branch-1\",\"requires_turn_complete\":false,\"run_id\":\"root\"}}\n\n{stream_body}data: [DONE]\n\n"
            )),
        )
        .await;
    }

    async fn mount_work_response(server: &MockServer, message: &str, response: ResponseTemplate) {
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/attachments"))
            .and(body_string_contains("\"request_id\":\"cli-attach-"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "attachment_id": "attachment-1"
            })))
            .up_to_n_times(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/turns"))
            .and(body_partial_json(json!({
                "attachment_id": "attachment-1",
                "message": message
            })))
            .respond_with(response)
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/attachments"))
            .and(body_string_contains("\"request_id\":\"cli-release-basis-"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "attachment_id": "release-observer-1",
                "branch_revision": 2,
                "control_basis": {
                    "writer_epoch": 7,
                    "canonical_root_hash": "sha256:root"
                }
            })))
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/works/work-1/branches/branch-1/control-operations",
            ))
            .and(body_partial_json(json!({
                "expected_branch_revision": 2,
                "expected_writer_epoch": 7,
                "expected_canonical_root_hash": "sha256:root",
                "command": {
                    "kind": "release_branch_control",
                    "attachment_id": "attachment-1"
                }
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "state": "succeeded",
                "outcome": "released"
            })))
            .expect(1)
            .mount(server)
            .await;
        for attachment_id in ["attachment-1", "release-observer-1"] {
            Mock::given(method("DELETE"))
                .and(path(format!(
                    "/v1/works/work-1/branches/branch-1/attachments/{attachment_id}"
                )))
                .respond_with(ResponseTemplate::new(204))
                .expect(1)
                .mount(server)
                .await;
        }
    }

    #[tokio::test]
    async fn work_turn_lost_receipt_releases_claim_without_resubmission() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path(
                "/v1/works/work-1/branches/branch-1/attachments/attachment-1",
            ))
            .respond_with(
                ResponseTemplate::new(409).set_body_json(json!({"code":"attachment_in_use"})),
            )
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        mount_work_response(
            &server,
            "goal",
            ResponseTemplate::new(503).set_body_string("unavailable"),
        )
        .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let error = run_work_turn(&api, "token", "work-1", "branch-1", "goal")
            .await
            .unwrap_err();
        assert!(
            error.contains("unconfirmed")
                && error.contains("unavailable")
                && !error.contains("cleanup"),
            "{error}"
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn work_stream_failures_release_control_before_returning_error() {
        for event_type in ["error", "run_error"] {
            let server = MockServer::start().await;
            let stream_body = format!(
                "data: {}\n\n",
                json!({"type": event_type, "message": "provider failed"})
            );
            mount_work_turn_fixture(&server, "Ship the feature", &stream_body).await;
            let api = ThinClient::new(&server.uri(), None).expect("client");
            let error = run_work_turn(&api, "token", "work-1", "branch-1", "Ship the feature")
                .await
                .expect_err("server failure must not become a successful Work turn");
            assert!(error.contains("provider failed"), "{error}");
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn work_turn_requires_confirmed_root_completion_and_releases_once() {
        for (run, status, expected) in [
            ("root", "failed", "failed"),
            ("root", "cancelled", "cancelled"),
            ("root", "paused", "paused"),
            ("child", "completed", "unconfirmed"),
        ] {
            let server = MockServer::start().await;
            let event = json!({"type":"run_finished","run_id":run,"owner_generation":1,
                "status":status,"index":2});
            mount_work_turn_fixture(&server, "goal", &format!("data: {event}\n\n")).await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let error = run_work_turn(&api, "token", "work-1", "branch-1", "goal")
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{event}: {error}");
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn work_stream_preserves_root_evidence_across_clients() {
        let mut cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../packages/sdk/src/__tests__/__fixtures__/sse/work-turn-receipts.json"
        ))
        .unwrap();
        let invalid: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../packages/sdk/src/__tests__/__fixtures__/sse/work-turn-invalid.json"
        ))
        .unwrap();
        cases.extend(invalid.into_iter().map(|frame| json!({
            "name": frame["type"], "text": "partial", "outcome": "unknown", "error": "Invalid Work event payload",
            "events": [
                {"type":"work_turn_started","schema_version":2,"work_id":"work-1","branch_id":"branch-1","run_id":"root","requires_turn_complete":false},
                {"type":"text_delta","content":"partial"}, frame,
                {"type":"run_finished","run_id":"root","owner_generation":4,"status":"completed"}
            ]
        })));
        let server = MockServer::start().await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let request = WorkTurnRequestV1 {
            request_id: "request-1".into(),
            attachment_id: "attachment-1".into(),
            message: "Continue".into(),
        };
        for case in cases {
            let body = case["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect::<String>();
            Mock::given(path("/v1/works/work-1/branches/branch-1/turns"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body + "data: [DONE]\n\n"))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            let stream = api.work_branch_turn_stream("token", "work-1", "branch-1", &request);
            let reply = observe_work_stream(stream, false, |_, _| {}).await;
            let name = &case["name"];
            assert_eq!(reply.text, case["text"], "{name}");
            let outcome = match reply.outcome {
                WorkContinueOutcome::Unknown(reason) => {
                    assert!(
                        reason.contains(case["error"].as_str().unwrap()),
                        "{name}: {reason}"
                    );
                    "unknown"
                }
                WorkContinueOutcome::Paused => "paused",
                WorkContinueOutcome::Completed => "completed",
                WorkContinueOutcome::Failed(error) => {
                    assert!(
                        error.contains(case["error"].as_str().unwrap()),
                        "{name}: {error}"
                    );
                    "failed"
                }
                other => panic!("{name}: {other:?}"),
            };
            assert_eq!(outcome, case["outcome"], "{name}");
        }
    }

    async fn mount_work_snapshot(server: &MockServer, receipt: &Value, reads: u64) {
        let mut graph = complete_graph();
        graph.basis.goal = receipt["overview"]["goal"]["goal"]
            .as_str()
            .unwrap()
            .to_owned();
        graph.validate().unwrap();
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(receipt))
            .expect(reads)
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .respond_with(ResponseTemplate::new(200).set_body_json(graph))
            .expect(1)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn start_work_uses_one_server_owned_loop_then_refreshes_the_task_graph() {
        let server = MockServer::start().await;
        let goal = "Ship the feature

Done when:
- The user accepts the result";
        let mut receipt = observation();
        receipt["overview"]["goal"]["goal"] = json!(goal);
        Mock::given(method("POST"))
            .and(path("/v1/works"))
            .and(header("authorization", "Bearer token"))
            .and(body_partial_json(json!({
                "goal": goal
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(&receipt))
            .expect(1)
            .mount(&server)
            .await;
        mount_work_turn_fixture(
            &server,
            goal,
            concat!(
                "data: {\"type\":\"text_delta\",\"content\":\"Working.\"}\n\n",
                "data: {\"type\":\"run_finished\",\"run_id\":\"root\",\"index\":2,\"owner_generation\":1,\"status\":\"completed\"}\n\n"
            ),
        )
        .await;
        mount_work_snapshot(&server, &receipt, 1).await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        start_work(
            &api,
            "token",
            WorkStartArgs {
                workspace: None,
                permission_mode: None,
                done_when: vec!["The user accepts the result".to_string()],
                goal: vec!["Ship".into(), "the".into(), "feature".into()],
            },
        )
        .await
        .expect("Start Work journey");
    }

    #[test]
    fn local_work_start_validates_workspace_and_headless_permission_before_network() {
        let root = tempfile::tempdir().expect("workspace fixture");
        let mut args = WorkStartArgs {
            workspace: Some(root.path().join("missing")),
            permission_mode: Some("auto".into()),
            done_when: vec!["All tests pass".into()],
            goal: vec!["Run".into(), "the".into(), "tests".into()],
        };
        let error = resolve_local_work_start(&args).expect_err("missing workspace must fail");
        assert!(error.contains("not accessible"), "{error}");

        args.workspace = Some(root.path().to_path_buf());
        args.permission_mode = None;
        let error = resolve_local_work_start(&args).expect_err("permission context is required");
        assert!(error.contains("explicit --permission-mode"), "{error}");

        args.permission_mode = Some("auto".into());
        let options = resolve_local_work_start(&args).expect("valid local Work options");
        assert_eq!(options.workspace, root.path().canonicalize().unwrap());
        assert_eq!(options.permission_mode, "auto");
        assert_eq!(
            options.goal,
            "Run the tests\n\nDone when:\n- All tests pass"
        );
    }

    #[tokio::test]
    async fn local_work_start_binds_session_for_chat_handoff() {
        let root = tempfile::tempdir().expect("workspace fixture");
        let goal = format!("Run the tests for {}", "界".repeat(200));
        let expected = format!("{goal}\n\nDone when:\n- All tests pass");
        let options = resolve_local_work_start(&WorkStartArgs {
            workspace: Some(root.path().to_path_buf()),
            permission_mode: Some("deny".into()),
            done_when: vec!["All tests pass".into()],
            goal: vec![goal],
        })
        .expect("local options");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "session_id": "session-1"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let mut receipt = observation();
        receipt["overview"]["goal"]["goal"] = json!(options.goal);
        Mock::given(method("POST"))
            .and(path("/v1/works/session-bindings/session-1"))
            .and(body_partial_json(json!({
                "goal": expected
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(&receipt))
            .expect(1)
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        let local = create_work_session(&api, "token", None).await.unwrap();
        let bound = bind_work_session(&api, None, "token", &local, &options.goal)
            .await
            .expect("Session-backed Work start");
        assert_eq!(local, "session-1");
        assert_eq!(options.goal, expected);
        assert_eq!(options.permission_mode, "deny");

        // Exercise the exact recovery command before any Chat history exists.
        use crate::cli::cli_config::cli_args::{Cli, Command};
        use clap::Parser;
        let advice = bound.before_chat_error(
            &api,
            Some("qa space"),
            &local,
            "Native capacity unavailable",
        );
        assert!(advice.contains("Native capacity unavailable"));
        assert!(!advice.contains(&expected));
        let command = advice
            .split('`')
            .find(|s| s.contains(" work continue "))
            .unwrap();
        let cli = Cli::try_parse_from(shell_words::split(command).unwrap()).unwrap();
        cli.validate_launch_options().unwrap();
        assert_eq!(cli.profile.as_deref(), Some("qa space"));
        assert_eq!(cli.api_url.as_deref(), Some(server.uri().as_str()));
        let api = ThinClient::new(cli.api_url.as_deref().unwrap(), None).unwrap();
        let Some(Command::Work(command)) = cli.command else {
            panic!("expected a Work command");
        };
        mount_work_snapshot(&server, &receipt, 2).await;
        mount_work_turn_fixture(
            &server,
            &expected,
            "data: {\"type\":\"run_finished\",\"run_id\":\"root\",\"index\":2,\"owner_generation\":1,\"status\":\"completed\"}\n\n",
        )
        .await;
        execute_work_command(command, "token", &api).await.unwrap();
        server.verify().await;
    }

    #[tokio::test]
    async fn local_work_start_does_not_hand_off_after_binding_failure() {
        let root = tempfile::tempdir().expect("workspace fixture");
        let options = resolve_local_work_start(&WorkStartArgs {
            workspace: Some(root.path().to_path_buf()),
            permission_mode: Some("auto".into()),
            done_when: Vec::new(),
            goal: vec!["Run tests".into()],
        })
        .expect("local options");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "session_id": "session-1"
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/works/session-bindings/session-1"))
            .respond_with(ResponseTemplate::new(409).set_body_string("workspace binding failed"))
            .expect(1)
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        let id = create_work_session(&api, "token", None).await.unwrap();
        let error = bind_work_session(&api, None, "token", &id, &options.goal)
            .await
            .expect_err("binding failure must prevent Chat handoff");
        assert!(
            error.contains("Start Work failed for Session session-1"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn saved_goal_requires_a_current_delivery_branch_and_valid_goal_before_attach() {
        for (branch, goal) in [("branch-2", "valid"), ("branch-1", " ")] {
            let server = MockServer::start().await;
            let mut receipt = observation();
            receipt["overview"]["goal"]["goal"] = json!(goal);
            Mock::given(method("GET"))
                .and(path("/v1/works/work-1"))
                .respond_with(ResponseTemplate::new(200).set_body_json(receipt))
                .expect(1)
                .mount(&server)
                .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            continue_work(
                &api,
                "token",
                WorkContinueArgs {
                    work_id: "work-1".into(),
                    branch: Some(branch.into()),
                    use_goal: true,
                    message: vec![],
                },
            )
            .await
            .unwrap_err();
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn continue_rejects_another_works_receipt_before_attaching() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(observation()))
            .expect(1)
            .mount(&server)
            .await;
        let api = ThinClient::new(&server.uri(), None).unwrap();
        let error = continue_work(
            &api,
            "token",
            WorkContinueArgs {
                work_id: "work-2".into(),
                branch: None,
                use_goal: false,
                message: vec!["continue".into()],
            },
        )
        .await
        .unwrap_err();
        assert!(error.contains("different Work"), "{error}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn invalid_binding_never_confirms_work_even_on_replay() {
        for (pointer, value) in [
            ("/overview/work_id", json!("   ")),
            ("/overview/delivery_branch/work_id", Value::Null),
            ("/overview/delivery_branch/work_id", json!("other")),
            ("/overview/delivery_branch/branch_id", json!(" ")),
            ("/overview/delivery_branch/branch_id", json!("bad/id")),
            ("/overview/delivery_branch/branch_id", json!("..")),
            ("/overview/work_id", json!("bad/id")),
            ("/overview/goal/goal", Value::Null),
            ("/overview/goal/goal", json!("another goal")),
        ] {
            let mut receipt = observation();
            if pointer == "/overview/work_id" {
                receipt["overview"]["delivery_branch"]["work_id"] = value.clone();
            }
            *receipt.pointer_mut(pointer).unwrap() = value;
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/works/session-bindings/session-1"))
                .respond_with(ResponseTemplate::new(200).set_body_json(receipt))
                .expect(2)
                .mount(&server)
                .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let err = bind_work_session(&api, None, "token", "session-1", "Ship the feature")
                .await
                .unwrap_err();
            assert!(err.contains("No Chat turn was sent"));
        }
    }

    #[tokio::test]
    async fn uncertain_binding_reuses_the_session_and_exact_request_once() {
        for recovered in [true, false] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sessions"))
                .respond_with(
                    ResponseTemplate::new(201).set_body_json(json!({"session_id":"session-1"})),
                )
                .expect(1)
                .mount(&server)
                .await;
            let route = "/v1/works/session-bindings/session-1";
            Mock::given(method("POST"))
                .and(path(route))
                .respond_with(ResponseTemplate::new(502))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            let receipt = if recovered { observation() } else { json!({}) };
            Mock::given(method("POST"))
                .and(path(route))
                .respond_with(ResponseTemplate::new(201).set_body_json(receipt))
                .expect(1)
                .mount(&server)
                .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let id = create_work_session(&api, "token", None).await.unwrap();
            let result = bind_work_session(&api, None, "token", &id, "Ship the feature").await;
            if recovered {
                result.unwrap();
            } else {
                assert!(result.unwrap_err().contains(" work binding session-1"));
            }
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[1].body, requests[2].body);
        }
    }

    #[tokio::test]
    async fn missing_attachment_identity_fails_before_a_turn_is_submitted() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/works/work-1/branches/branch-1/attachments"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "attachment_epoch": 1
            })))
            .expect(1)
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        let error = run_work_turn(
            &api,
            "token",
            "work-1",
            "branch-1",
            "Do not submit this turn",
        )
        .await
        .expect_err("missing attachment identity must fail closed");
        assert!(error.contains("attachment_id"));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn task_graph_pages_are_aggregated_at_one_pinned_revision() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .respond_with(ResponseTemplate::new(200).set_body_json(graph()))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .and(query_param("graph_revision", "1"))
            .and(query_param("item_offset", "1"))
            .and(query_param("dependency_offset", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(graph_continuation(1)))
            .expect(1)
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        let graph = load_task_graph(&api, "token", "work-1", "branch-1")
            .await
            .expect("pinned graph");
        assert_eq!(graph.items.entries.len(), 2);
        assert!(graph.next_cursor.is_none());
    }

    #[tokio::test]
    async fn task_graph_pagination_rejects_a_replan_between_pages() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .respond_with(ResponseTemplate::new(200).set_body_json(graph()))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/works/work-1/branches/branch-1/task-graph"))
            .and(query_param("graph_revision", "1"))
            .and(query_param("item_offset", "1"))
            .and(query_param("dependency_offset", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(graph_continuation(2)))
            .mount(&server)
            .await;

        let api = ThinClient::new(&server.uri(), None).expect("client");
        let error = load_task_graph(&api, "token", "work-1", "branch-1")
            .await
            .expect_err("mixed graph revisions must fail closed");
        assert!(error.contains("pinned cursor"), "{error}");
    }
}

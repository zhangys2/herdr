use std::time::Duration;

use bytes::Bytes;

use crate::api::schema::{
    AgentNewParams, AgentPaneNameParams, AgentPromptParams, AgentRenameParams, AgentRestartParams,
    AgentSendKeysParams, AgentStartParams, AgentTarget, PaneReadResult, ResponseResult,
};
use crate::app::App;

use super::responses::{encode_error, encode_error_body, encode_success};

const AGENT_PROMPT_SUBMIT_DELAY: Duration = Duration::from_millis(300);

// Codex's Windows input reader does not surface bracketed paste. It detects the prompt as a
// "paste burst" and, while that burst is buffered, rewrites a following Enter into a newline
// instead of submitting. The burst only flushes after an idle timeout, so any size-based delay is
// a timing guess that fails when ConPTY delivery lags it. Codex flushes a buffered burst
// synchronously when it receives a non-character key, so appending one after the paste gives the
// submission a deterministic paste boundary regardless of prompt size or delivery speed.
#[cfg(windows)]
fn append_codex_paste_boundary(runtime: &crate::terminal::TerminalRuntime, text: &mut Vec<u8>) {
    let keys = match crate::app::api_helpers::encode_api_keys(runtime, &["right".to_string()]) {
        Ok(keys) => keys,
        Err(key) => {
            tracing::warn!(key = %key, "failed to encode Codex paste boundary key");
            return;
        }
    };
    if let Some(key) = keys.into_iter().find(|bytes| !bytes.is_empty()) {
        text.extend_from_slice(&key);
    }
}

impl App {
    pub(super) fn handle_agent_list(&mut self, id: String) -> String {
        encode_success(
            id,
            ResponseResult::AgentList {
                agents: self.collect_agent_infos(),
            },
        )
    }

    pub(super) fn handle_agent_get(&mut self, id: String, target: AgentTarget) -> String {
        self.reconcile_managed_agent_target(&target.target);
        let agent = match self.agent_info_for_target(&target.target, !target.metadata_only) {
            Ok(agent) => agent,
            Err(err) => return encode_error_body(id, self.agent_target_error_body(err)),
        };

        encode_success(id, ResponseResult::AgentInfo { agent })
    }

    pub(super) fn handle_agent_focus(&mut self, id: String, target: AgentTarget) -> String {
        let agent = match self.focus_agent_target(&target.target) {
            Ok(agent) => agent,
            Err(err) => return encode_error_body(id, self.agent_target_error_body(err)),
        };

        encode_success(id, ResponseResult::AgentInfo { agent })
    }

    pub(super) fn handle_agent_rename(&mut self, id: String, params: AgentRenameParams) -> String {
        let agent = match self.rename_agent_target(&params.target, params.name) {
            Ok(agent) => agent,
            Err(err) => return encode_error_body(id, self.agent_rename_error_body(err)),
        };

        encode_success(id, ResponseResult::AgentInfo { agent })
    }

    pub(super) fn handle_agent_pane_name(
        &mut self,
        id: String,
        params: AgentPaneNameParams,
    ) -> String {
        match self.set_pane_name(&params.target, params.name) {
            Ok(pane) => encode_success(id, ResponseResult::PaneInfo { pane }),
            Err(err) => encode_error_body(id, self.agent_rename_error_body(err)),
        }
    }

    pub(super) fn handle_agent_start(&mut self, id: String, params: AgentStartParams) -> String {
        let (agent, argv) = match self.start_agent(params) {
            Ok(started) => started,
            Err(err) => return encode_error_body(id, self.agent_start_error_body(err)),
        };

        encode_success(id, ResponseResult::AgentStarted { agent, argv })
    }

    pub(super) fn handle_agent_restart(
        &mut self,
        id: String,
        params: AgentRestartParams,
    ) -> String {
        let (agent, argv) = match self.restart_agent(params) {
            Ok(started) => started,
            Err(err) => return encode_error_body(id, self.agent_restart_error_body(err)),
        };

        encode_success(id, ResponseResult::AgentStarted { agent, argv })
    }

    pub(crate) fn handle_deferred_agent_api_request(
        &mut self,
        request: crate::api::schema::Request,
        respond_to: std::sync::mpsc::Sender<String>,
    ) -> bool {
        let id = request.id;
        let (params, agent_new, dispatch_context) = match request.method {
            crate::api::schema::Method::AgentPrompt(params) => (params, false, None),
            crate::api::schema::Method::AgentNew(mut new) => {
                if !new.timeout_is_valid() {
                    let response = encode_error(
                        id.clone(),
                        "invalid_agent_timeout",
                        AgentNewParams::INVALID_TIMEOUT_MESSAGE,
                    );
                    let _ = respond_to.send(response);
                    return true;
                }
                let context = new.dispatch_context.take();
                (agent_new_prompt_params(new), true, context)
            }
            _ => return false,
        };
        if dispatch_context.as_ref().is_some_and(|context| {
            context
                .deadline
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        }) {
            let _ = respond_to.send(agent_new_submission_expired(id));
            return true;
        }
        let validated =
            match self.validate_agent_prompt(id, &params, agent_new, dispatch_context.as_ref()) {
                Ok(validated) => validated,
                Err(response) => {
                    let _ = respond_to.send(response);
                    return true;
                }
            };
        if agent_new && dispatch_context.is_none() {
            let _ = respond_to.send(encode_error(
                validated.id,
                "agent_identity_unknown",
                "agent.new requires a preflight terminal and pane identity",
            ));
            return true;
        }
        let (handoff_tx, handoff_rx) = std::sync::mpsc::channel::<(
            String,
            crate::api::schema::AgentInfo,
            std::sync::mpsc::Receiver<std::io::Result<()>>,
        )>();
        let waiter_respond_to = respond_to.clone();
        let spawned = crate::thread_spawn::spawn_named("herdr-agent-prompt", move || {
            let Ok((id, agent, completion)) = handoff_rx.recv() else {
                return;
            };
            let response = match completion.recv() {
                Ok(Ok(())) => encode_success(id, ResponseResult::AgentPrompted { agent }),
                Ok(Err(err)) if err.kind() == std::io::ErrorKind::TimedOut => {
                    encode_error(id, "timeout", err.to_string())
                }
                Ok(Err(err)) => encode_error(id, "agent_prompt_failed", err.to_string()),
                Err(_) => encode_error(id, "agent_prompt_failed", "pty actor closed"),
            };
            let _ = waiter_respond_to.send(response);
        });
        if let Err(err) = spawned {
            tracing::warn!(err = %err, "failed to spawn agent prompt thread");
            let _ = respond_to.send(encode_error(
                validated.id,
                "agent_prompt_failed",
                format!("could not start prompt completion waiter: {err}"),
            ));
            return true;
        }
        match self.submit_agent_prompt(validated) {
            Ok(submission) => {
                let _ = handoff_tx.send(submission);
            }
            Err(response) => {
                let _ = respond_to.send(response);
            }
        }
        true
    }

    /// Runs every check that can reject a prompt without touching the pane.
    fn validate_agent_prompt(
        &self,
        id: String,
        params: &AgentPromptParams,
        agent_new: bool,
        dispatch_context: Option<&crate::api::schema::AgentNewDispatchContext>,
    ) -> Result<ValidatedAgentPrompt, String> {
        if !agent_new && params.text.is_empty() {
            return Err(encode_error(
                id,
                "empty_agent_prompt",
                "agent prompt must not be empty",
            ));
        }
        let resolved = match self.resolve_agent_target(&params.target) {
            Ok(resolved) => resolved,
            Err(err) => return Err(encode_error_body(id, self.agent_target_error_body(err))),
        };
        let Some(terminal_id) = self
            .state
            .workspaces
            .get(resolved.ws_idx)
            .and_then(|workspace| workspace.terminal_id(resolved.pane_id))
            .cloned()
        else {
            return Err(agent_not_found(id, &params.target));
        };
        let Some(terminal) = self.state.terminals.get(&terminal_id) else {
            return Err(agent_not_found(id, &params.target));
        };
        let (expected_agent, command) = if agent_new {
            let Some((agent, command)) = terminal
                .effective_known_agent()
                .and_then(|agent| Some((agent, crate::detect::new_conversation_command(agent)?)))
            else {
                return Err(encode_error(
                    id,
                    "unsupported_agent_kind",
                    "agent.new is not supported for this agent",
                ));
            };
            match terminal.state {
                crate::detect::AgentState::Idle => {}
                crate::detect::AgentState::Working => {
                    return Err(encode_error(
                        id,
                        "agent_working",
                        format!("agent {} is already working", params.target),
                    ))
                }
                crate::detect::AgentState::Blocked => {
                    return Err(encode_error(
                        id,
                        "agent_blocked",
                        format!(
                            "agent {} is blocked and requires interactive input",
                            params.target
                        ),
                    ))
                }
                crate::detect::AgentState::Unknown => {
                    return Err(agent_not_ready(id, &params.target))
                }
            };
            (agent, Some(command))
        } else {
            if terminal.state == crate::detect::AgentState::Blocked {
                return Err(encode_error(
                    id,
                    "agent_blocked",
                    format!(
                        "agent {} is blocked and requires interactive input",
                        params.target
                    ),
                ));
            }
            let Some(expected_agent) = terminal.effective_known_agent() else {
                return Err(agent_not_ready(id, &params.target));
            };
            (expected_agent, None)
        };
        if terminal.managed_agent_launch_pending() {
            return Err(agent_not_ready(id, &params.target));
        }
        let Some(runtime) = self.lookup_runtime_sender(resolved.ws_idx, resolved.pane_id) else {
            return Err(agent_not_found(id, &params.target));
        };
        if !super::super::agents::runtime_hosts_agent(runtime, expected_agent) {
            return Err(encode_error(
                id,
                "agent_not_ready",
                format!(
                    "agent {} is no longer the pane foreground process",
                    params.target
                ),
            ));
        }
        let Some(agent) = self.agent_info(resolved.ws_idx, resolved.pane_id) else {
            return Err(agent_not_found(id, &params.target));
        };
        if dispatch_context.is_some_and(|context| {
            agent.terminal_id != context.expected_terminal_id
                || agent.pane_id != context.expected_pane_id
        }) {
            return Err(encode_error(
                id,
                "agent_not_running",
                "agent.new target no longer resolves to the preflight pane",
            ));
        }
        let submission_deadline = if agent_new {
            dispatch_context.and_then(|context| context.deadline)
        } else {
            params
                .wait
                .as_ref()
                .and_then(|wait| wait.submission_deadline)
        };
        Ok(ValidatedAgentPrompt {
            id,
            target: params.target.clone(),
            ws_idx: resolved.ws_idx,
            pane_id: resolved.pane_id,
            expected_agent,
            agent,
            text: command.unwrap_or(&params.text).to_owned(),
            submission_deadline,
            agent_new,
        })
    }

    fn submit_agent_prompt(
        &mut self,
        validated: ValidatedAgentPrompt,
    ) -> Result<
        (
            String,
            crate::api::schema::AgentInfo,
            std::sync::mpsc::Receiver<std::io::Result<()>>,
        ),
        String,
    > {
        let ValidatedAgentPrompt {
            id,
            target,
            ws_idx,
            pane_id,
            expected_agent,
            agent,
            text,
            submission_deadline,
            agent_new,
        } = validated;
        let Some(runtime) = self.lookup_runtime_sender(ws_idx, pane_id) else {
            return Err(agent_not_found(id, &target));
        };
        if submission_deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            return Err(if agent_new {
                agent_new_submission_expired(id)
            } else {
                encode_error(
                    id,
                    "timeout",
                    "agent prompt expired before input submission; input was not sent",
                )
            });
        }
        if expected_agent == crate::detect::Agent::GithubCopilot {
            let focus = match crate::ghostty::encode_focus(crate::ghostty::FocusEvent::Gained) {
                Ok(focus) => focus,
                Err(err) => {
                    return Err(encode_error(id, "agent_prompt_failed", err.to_string()));
                }
            };
            if let Err(err) = runtime.try_send_bytes(Bytes::from(focus)) {
                return Err(encode_error(id, "agent_prompt_failed", err.to_string()));
            }
        }
        let (text, enter) = crate::app::api_helpers::encode_api_submission_parts(runtime, &text);
        #[cfg(windows)]
        let text = if expected_agent == crate::detect::Agent::Codex {
            let mut text = text;
            append_codex_paste_boundary(runtime, &mut text);
            text
        } else {
            text
        };
        let completion = runtime
            .queue_user_input_submission(
                Bytes::from(text),
                Bytes::from(enter),
                AGENT_PROMPT_SUBMIT_DELAY,
                submission_deadline,
            )
            .map_err(|err| encode_error(id.clone(), "agent_prompt_failed", err.to_string()))?;
        Ok((id, agent, completion))
    }

    pub(super) fn handle_agent_read(
        &mut self,
        id: String,
        params: crate::api::schema::AgentReadParams,
    ) -> String {
        let resolved = match self.resolve_agent_target(&params.target) {
            Ok(resolved) => resolved,
            Err(err) => return encode_error_body(id, self.agent_target_error_body(err)),
        };
        let Some((pane, workspace_id)) = self.lookup_runtime(resolved.ws_idx, resolved.pane_id)
        else {
            return agent_not_found(id, &params.target);
        };
        let snapshot = crate::app::api_helpers::read_terminal_snapshot(
            pane,
            params.source,
            params.format,
            params.lines,
        );

        encode_success(
            id,
            ResponseResult::PaneRead {
                read: PaneReadResult {
                    pane_id: self
                        .public_pane_id(resolved.ws_idx, resolved.pane_id)
                        .unwrap_or_else(|| params.target.clone()),
                    workspace_id,
                    tab_id: self
                        .public_tab_id(resolved.ws_idx, resolved.tab_idx)
                        .unwrap(),
                    source: params.source,
                    format: params.format,
                    text: snapshot.text,
                    revision: 0,
                    truncated: snapshot.truncated,
                },
            },
        )
    }

    pub(super) fn handle_agent_explain(&mut self, id: String, target: AgentTarget) -> String {
        let resolved = match self.resolve_agent_target(&target.target) {
            Ok(resolved) => resolved,
            Err(err) => return encode_error_body(id, self.agent_target_error_body(err)),
        };
        let Some((pane, _workspace_id)) = self.lookup_runtime(resolved.ws_idx, resolved.pane_id)
        else {
            return agent_not_found(id, &target.target);
        };
        let Some(terminal_id) = self
            .state
            .workspaces
            .get(resolved.ws_idx)
            .and_then(|workspace| workspace.terminal_id(resolved.pane_id))
        else {
            return agent_not_found(id, &target.target);
        };
        let Some(terminal) = self.state.terminals.get(terminal_id) else {
            return agent_not_found(id, &target.target);
        };
        if terminal.full_lifecycle_hook_authority_active() {
            let explain = serde_json::json!({
                "agent": terminal.effective_agent_label().unwrap_or("unknown"),
                "state": crate::detect::manifest::agent_state_label(terminal.state),
                "manifest_source": null,
                "manifest_version": null,
                "cached_remote_version": null,
                "local_override_shadowing_remote": false,
                "remote_update_status": null,
                "remote_update_error": null,
                "matched_rule": null,
                "visible_idle": false,
                "visible_blocker": false,
                "visible_working": false,
                "screen_detection_skipped": true,
                "screen_detection_skip_reason": "full_lifecycle_hook_authority",
                "skip_state_update": false,
                "skipped_update_reason": null,
                "fallback_reason": null,
                "warning": null,
                "evaluated_rules": [],
            });
            return encode_success(id, ResponseResult::AgentExplain { explain });
        }
        let Some(agent) = terminal.effective_known_agent().or(terminal.detected_agent) else {
            return encode_error(
                id,
                "agent_explain_unavailable",
                format!(
                    "agent target {} does not have a detected agent label",
                    target.target
                ),
            );
        };

        let screen = pane.detection_text();
        let osc_title = pane.agent_osc_title();
        let osc_progress = pane.agent_osc_progress();
        let explain = crate::detect::manifest::explain_with_input(
            agent,
            crate::detect::manifest::DetectionInput {
                screen: &screen,
                osc_title: &osc_title,
                osc_progress: &osc_progress,
            },
        );
        let value = crate::detect::manifest::explain_to_json_value(&explain);

        encode_success(id, ResponseResult::AgentExplain { explain: value })
    }

    pub(super) fn handle_agent_send_keys(
        &mut self,
        id: String,
        params: AgentSendKeysParams,
    ) -> String {
        let resolved = match self.resolve_agent_target(&params.target) {
            Ok(resolved) => resolved,
            Err(err) => return encode_error_body(id, self.agent_target_error_body(err)),
        };
        let Some(terminal_id) = self
            .state
            .workspaces
            .get(resolved.ws_idx)
            .and_then(|workspace| workspace.terminal_id(resolved.pane_id))
        else {
            return agent_not_found(id, &params.target);
        };
        let Some(expected_agent) = self
            .state
            .terminals
            .get(terminal_id)
            .and_then(|terminal| terminal.effective_known_agent())
        else {
            return agent_not_ready(id, &params.target);
        };
        let Some(runtime) = self.lookup_runtime_sender(resolved.ws_idx, resolved.pane_id) else {
            return agent_not_found(id, &params.target);
        };
        if !super::super::agents::runtime_hosts_agent(runtime, expected_agent) {
            return agent_not_ready(id, &params.target);
        }
        let encoded = match super::super::api_helpers::encode_api_keys(runtime, &params.keys) {
            Ok(encoded) => encoded,
            Err(key) => {
                return encode_error(id, "invalid_key", format!("unsupported key {key}"));
            }
        };
        let bytes: Vec<u8> = encoded.into_iter().flatten().collect();
        if let Err(err) = runtime.try_send_bytes(Bytes::from(bytes)) {
            return encode_error(id, "agent_send_keys_failed", err.to_string());
        }

        encode_success(id, ResponseResult::Ok {})
    }
}

fn agent_new_prompt_params(new: AgentNewParams) -> AgentPromptParams {
    AgentPromptParams {
        target: new.target,
        text: String::new(),
        wait: None,
    }
}

fn agent_new_submission_expired(id: String) -> String {
    encode_error(
        id,
        "agent_new_not_submitted",
        "agent.new expired before input submission; input was not sent",
    )
}

struct ValidatedAgentPrompt {
    id: String,
    target: String,
    ws_idx: usize,
    pane_id: crate::layout::PaneId,
    expected_agent: crate::detect::Agent,
    agent: crate::api::schema::AgentInfo,
    text: String,
    submission_deadline: Option<std::time::Instant>,
    agent_new: bool,
}

fn agent_not_ready(id: String, target: &str) -> String {
    encode_error(
        id,
        "agent_not_ready",
        format!("agent {target} is not an active named agent"),
    )
}

fn agent_not_found(id: String, target: &str) -> String {
    encode_error(
        id,
        "agent_not_found",
        format!("agent target {target} not found"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::schema::{AgentStatus, SuccessResponse},
        app::Mode,
        config::Config,
        detect::{Agent, AgentState},
        workspace::Workspace,
    };

    fn app_with_agent() -> App {
        let (_api_tx, api_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut app = App::new(
            &Config::default(),
            crate::app::AppPolicy::TEST,
            None,
            api_rx,
            crate::api::EventHub::default(),
        );
        app.state.workspaces = vec![Workspace::test_new("agent")];
        app.state.ensure_test_terminals();
        app.state.active = Some(0);
        app.state.selected = 0;
        app.state.mode = Mode::Terminal;
        app
    }

    fn start_deferred_agent_prompt(
        app: &mut App,
        id: &str,
        params: AgentPromptParams,
    ) -> std::sync::mpsc::Receiver<String> {
        let (respond_to, response_rx) = std::sync::mpsc::channel();
        assert!(app.handle_deferred_agent_api_request(
            crate::api::schema::Request {
                id: id.into(),
                method: crate::api::schema::Method::AgentPrompt(params),
            },
            respond_to,
        ));
        response_rx
    }

    fn run_deferred_agent_prompt(app: &mut App, id: &str, params: AgentPromptParams) -> String {
        start_deferred_agent_prompt(app, id, params)
            .recv_timeout(Duration::from_secs(1))
            .expect("agent prompt responds after submission")
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_codex_prompt_flushes_paste_burst_before_enter() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::Codex), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        let response = run_deferred_agent_prompt(
            &mut app,
            "req",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "A != B".into(),
                wait: None,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        assert!(matches!(
            success.result,
            ResponseResult::AgentPrompted { .. }
        ));
        // The non-character key must precede Enter so Codex commits the paste burst first.
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"A != B\x1b[C"));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
    }

    #[tokio::test]
    async fn a_false_process_exit_makes_a_named_live_agent_unreachable_by_name() {
        // Reproduces the registration loss reported on #3225 by rszrszrsz:
        // a live agent pane with an assigned name stops resolving by that name
        // while its process keeps running, and renaming is the only recovery.
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let observed_at = std::time::Instant::now();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_detected_state(Some(Agent::Pi), AgentState::Working);
        terminal.set_agent_name("reviewer".into());

        let found = app.handle_agent_get(
            "req:before".into(),
            AgentTarget {
                target: "reviewer".into(),
                metadata_only: false,
            },
        );
        assert!(
            serde_json::from_str::<SuccessResponse>(&found).is_ok(),
            "the assigned name must resolve while the agent is running: {found}"
        );

        // One process-exit observation, then the same agent is observed alive
        // again on the next probe - the process never actually went away.
        app.handle_internal_event(crate::events::AppEvent::StateChanged {
            pane_id,
            agent: Some(Agent::Pi),
            state: AgentState::Idle,
            visible_blocker: false,
            blocked_summary: None,
            visible_working: false,
            process_exited: true,
            observed_at,
        });
        app.handle_internal_event(crate::events::AppEvent::AgentProcessDetected {
            pane_id,
            agent: Agent::Pi,
            launch_session: None,
            launch_telemetry: Default::default(),
            observed_at: observed_at + std::time::Duration::from_secs(1),
        });

        let terminal = &app.state.terminals[&terminal_id];
        assert_eq!(
            terminal.detected_agent,
            Some(Agent::Pi),
            "the agent process is still there"
        );

        let after = app.handle_agent_get(
            "req:after".into(),
            AgentTarget {
                target: "reviewer".into(),
                metadata_only: false,
            },
        );
        assert!(
            serde_json::from_str::<SuccessResponse>(&after).is_ok(),
            "a live agent must stay reachable by its assigned name: {after}"
        );
    }

    #[tokio::test]
    async fn agent_prompt_sends_text_then_delays_enter() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::OpenCode), AgentState::Working);
        let (runtime, mut rx) =
            crate::terminal::TerminalRuntime::test_with_channel_and_scrollback_bytes(
                80, 24, 0, b"", 2,
            );
        runtime.test_process_pty_bytes(b"\x1b[?2004h");
        app.state.insert_test_runtime(pane_id, runtime);

        let public_pane_id = app.public_pane_id(0, pane_id).unwrap();
        let bracketed_started = std::time::Instant::now();
        let response_rx = start_deferred_agent_prompt(
            &mut app,
            "req",
            AgentPromptParams {
                target: public_pane_id,
                text: "A != B".into(),
                wait: None,
            },
        );
        assert!(response_rx.try_recv().is_err());
        let response = response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("agent prompt responds after submission");
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentPrompted { agent, .. } = success.result else {
            panic!("expected prompted response");
        };
        assert_eq!(agent.name.as_deref(), Some("reviewer"));
        assert_eq!(
            rx.try_recv().unwrap(),
            Bytes::from_static(b"\x1b[200~A != B\x1b[201~")
        );
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
        assert!(bracketed_started.elapsed() >= AGENT_PROMPT_SUBMIT_DELAY);

        app.lookup_runtime_sender(0, pane_id)
            .unwrap()
            .test_process_pty_bytes(b"\x1b[?2004l");
        let raw_started = std::time::Instant::now();
        let raw = run_deferred_agent_prompt(
            &mut app,
            "req-raw",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "A != B".into(),
                wait: None,
            },
        );
        let raw: SuccessResponse = serde_json::from_str(&raw).unwrap();
        assert!(matches!(raw.result, ResponseResult::AgentPrompted { .. }));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"A != B"));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
        assert!(raw_started.elapsed() >= AGENT_PROMPT_SUBMIT_DELAY);

        let rejected = run_deferred_agent_prompt(
            &mut app,
            "req-label",
            AgentPromptParams {
                target: "opencode".into(),
                text: "wrong target".into(),
                wait: None,
            },
        );
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&rejected).unwrap();
        assert_eq!(error.error.code, "agent_not_found");
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn agent_prompt_waiter_spawn_failure_fails_before_submitting() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::OpenCode), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        crate::thread_spawn::test_hook::fail_next_spawns(1);
        let response = run_deferred_agent_prompt(
            &mut app,
            "req",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "hello".into(),
                wait: None,
            },
        );

        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_prompt_failed");
        std::thread::sleep(AGENT_PROMPT_SUBMIT_DELAY * 2);
        assert!(rx.try_recv().is_err(), "a failed prompt must not be sent");
    }

    #[tokio::test]
    async fn agent_prompt_validation_errors_win_over_waiter_spawn_failure() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::OpenCode), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        for (target, text, code) in [
            ("reviewer", "", "empty_agent_prompt"),
            ("missing", "hello", "agent_not_found"),
        ] {
            crate::thread_spawn::test_hook::fail_next_spawns(1);
            let response = run_deferred_agent_prompt(
                &mut app,
                "req",
                AgentPromptParams {
                    target: target.into(),
                    text: text.into(),
                    wait: None,
                },
            );

            let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
            assert_eq!(error.error.code, code);
            assert!(
                crate::thread_spawn::spawn_named("probe", || {}).is_err(),
                "a rejected prompt must not start a waiter thread"
            );
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn agent_prompt_rejects_blocked_agent_without_writing() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::GithubCopilot), AgentState::Blocked);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        let response = run_deferred_agent_prompt(
            &mut app,
            "req",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "unrelated prompt".into(),
                wait: None,
            },
        );

        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_blocked");
        assert!(
            tokio::time::timeout(
                AGENT_PROMPT_SUBMIT_DELAY + Duration::from_millis(100),
                rx.recv()
            )
            .await
            .is_err(),
            "blocked prompt wrote or scheduled terminal input"
        );
    }

    #[tokio::test]
    async fn agent_prompt_and_keys_accept_hook_reported_vibe() {
        let mut vibe_app = app_with_agent();
        let pane_id = vibe_app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = vibe_app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = vibe_app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("vibe-smoke".into());
        terminal.set_hook_authority_with_session_ref(
            "mistral-vibe".into(),
            "vibe".into(),
            AgentState::Idle,
            None,
            Some(
                crate::agent_resume::AgentSessionRef::id("vibe-prompt-session")
                    .expect("valid Vibe session ID"),
            ),
            Some(1),
        );
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        vibe_app.state.insert_test_runtime(pane_id, runtime);

        let explained = vibe_app.handle_agent_explain(
            "req-explain".into(),
            AgentTarget {
                target: "vibe-smoke".into(),
                metadata_only: false,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&explained).unwrap();
        let ResponseResult::AgentExplain { explain } = success.result else {
            panic!("expected agent explanation");
        };
        assert_eq!(explain["agent"], "vibe");
        assert_eq!(explain["state"], "idle");
        assert_eq!(
            explain["screen_detection_skip_reason"],
            "full_lifecycle_hook_authority"
        );

        let keys = vibe_app.handle_agent_send_keys(
            "req-keys".into(),
            AgentSendKeysParams {
                target: "vibe-smoke".into(),
                keys: vec!["up".into()],
            },
        );
        let success: SuccessResponse = serde_json::from_str(&keys).unwrap();
        assert!(matches!(success.result, ResponseResult::Ok {}));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\x1b[A"));

        let pane_target = vibe_app.public_pane_id(0, pane_id).unwrap();
        let prompted = run_deferred_agent_prompt(
            &mut vibe_app,
            "req-prompt",
            AgentPromptParams {
                target: pane_target,
                text: "VIBE_PROMPT_TEST".into(),
                wait: None,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&prompted).unwrap();
        assert!(matches!(
            success.result,
            ResponseResult::AgentPrompted { .. }
        ));
        assert_eq!(
            rx.try_recv().unwrap(),
            Bytes::from_static(b"VIBE_PROMPT_TEST")
        );
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
        assert!(rx.try_recv().is_err());

        let mut custom_app = app_with_agent();
        let pane_id = custom_app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = custom_app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = custom_app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("custom-live".into());
        terminal.set_hook_authority_with_session_ref(
            "custom-reporter".into(),
            "unknown-agent".into(),
            AgentState::Idle,
            None,
            None,
            Some(1),
        );
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        custom_app.state.insert_test_runtime(pane_id, runtime);
        let rejected = custom_app.handle_agent_send_keys(
            "req-custom".into(),
            AgentSendKeysParams {
                target: "custom-live".into(),
                keys: vec!["enter".into()],
            },
        );
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&rejected).unwrap();
        assert_eq!(error.error.code, "agent_not_ready");
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn agent_prompt_focuses_copilot_before_submitting() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::GithubCopilot), AgentState::Idle);
        let (runtime, mut rx) =
            crate::terminal::TerminalRuntime::test_with_channel_and_scrollback_bytes(
                80, 24, 0, b"", 3,
            );
        runtime.test_process_pty_bytes(b"\x1b[?2004h");
        app.state.insert_test_runtime(pane_id, runtime);

        let response = run_deferred_agent_prompt(
            &mut app,
            "req",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "A != B".into(),
                wait: None,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        assert!(matches!(
            success.result,
            ResponseResult::AgentPrompted { .. }
        ));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\x1b[I"));
        assert_eq!(
            rx.try_recv().unwrap(),
            Bytes::from_static(b"\x1b[200~A != B\x1b[201~")
        );
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
    }

    #[tokio::test]
    async fn agent_send_keys_validates_every_key_before_writing() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::Pi), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        let rejected = app.handle_agent_send_keys(
            "req-invalid".into(),
            AgentSendKeysParams {
                target: "reviewer".into(),
                keys: vec!["enter".into(), "not-a-key".into()],
            },
        );
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&rejected).unwrap();
        assert_eq!(error.error.code, "invalid_key");
        assert!(rx.try_recv().is_err());

        let sent = app.handle_agent_send_keys(
            "req-valid".into(),
            AgentSendKeysParams {
                target: "reviewer".into(),
                keys: vec!["up".into(), "enter".into()],
            },
        );
        let success: SuccessResponse = serde_json::from_str(&sent).unwrap();
        assert!(matches!(success.result, ResponseResult::Ok {}));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\x1b[A\r"));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn agent_prompt_rejects_managed_agent_while_startup_is_pending() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        let now = std::time::Instant::now();
        terminal.begin_managed_agent(
            "reviewer".into(),
            Agent::OpenCode,
            now,
            std::time::Duration::from_secs(3),
            std::time::Duration::from_secs(10),
        );
        terminal.set_detected_state(Some(Agent::OpenCode), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);

        let response = run_deferred_agent_prompt(
            &mut app,
            "req-pending",
            AgentPromptParams {
                target: "reviewer".into(),
                text: "A != B".into(),
                wait: None,
            },
        );
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_not_ready");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn agent_get_and_list_expose_cwd_exists_and_exited_status() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let existing_cwd = std::env::current_dir().unwrap();
        let missing_cwd = existing_cwd.join("__herdr_missing_cwd_for_agent_status_test__");
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.cwd = missing_cwd;
        terminal.set_detected_state(Some(Agent::Pi), AgentState::Working);
        terminal.set_agent_name("reviewer".into());

        let get = |app: &mut App| {
            let response = app.handle_agent_get(
                "get".into(),
                AgentTarget {
                    target: "reviewer".into(),
                    metadata_only: false,
                },
            );
            let success: SuccessResponse = serde_json::from_str(&response).unwrap();
            let ResponseResult::AgentInfo { agent } = success.result else {
                panic!("expected agent info: {response}");
            };
            agent
        };
        let missing = get(&mut app);
        assert!(!missing.cwd_exists);
        assert_eq!(missing.agent_status, AgentStatus::Working);

        app.state.terminals.get_mut(&terminal_id).unwrap().cwd = existing_cwd;
        let present = get(&mut app);
        assert!(present.cwd_exists);

        let response = app.handle_agent_list("list".into());
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentList { agents } = success.result else {
            panic!("expected agent list: {response}");
        };
        assert_eq!(agents.len(), 1);
        assert!(agents[0].cwd_exists);

        app.handle_internal_event(crate::events::AppEvent::StateChanged {
            pane_id,
            agent: Some(Agent::Pi),
            state: AgentState::Idle,
            visible_blocker: false,
            blocked_summary: None,
            visible_working: false,
            process_exited: true,
            observed_at: std::time::Instant::now(),
        });
        let exited = get(&mut app);
        assert_eq!(exited.agent_status, AgentStatus::Exited);
        assert!(exited.cwd_exists);

        app.handle_internal_event(crate::events::AppEvent::StateChanged {
            pane_id,
            agent: None,
            state: AgentState::Unknown,
            visible_blocker: false,
            blocked_summary: None,
            visible_working: false,
            process_exited: false,
            observed_at: std::time::Instant::now(),
        });
        let pane = app.pane_metadata(0, pane_id).unwrap();
        assert_eq!(pane.agent_status, AgentStatus::Exited);
        assert!(pane.cwd_exists);
    }

    #[test]
    fn agent_get_and_list_expose_blocked_summary() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        {
            let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
            terminal.set_detected_state(Some(Agent::Pi), AgentState::Working);
            terminal.set_agent_name("reviewer".into());
        }
        let summary = crate::api::schema::BlockedSummary {
            kind: "permission_approval".into(),
            prompt: Some("Allow once?".into()),
            choices: vec!["Allow once".into(), "Deny".into()],
            summary: Some("Permission needed".into()),
        };
        let report = |app: &mut App, state: AgentState, blocked_summary| {
            app.handle_internal_event(crate::events::AppEvent::StateChanged {
                pane_id,
                agent: Some(Agent::Pi),
                state,
                visible_blocker: state == AgentState::Blocked,
                blocked_summary,
                visible_working: false,
                process_exited: false,
                observed_at: std::time::Instant::now(),
            });
        };
        let pane_target = app.public_pane_id(0, pane_id).unwrap();
        let get = |app: &mut App, target: &str| {
            let response = app.handle_agent_get(
                "get".into(),
                AgentTarget {
                    target: target.into(),
                    metadata_only: false,
                },
            );
            let success: SuccessResponse = serde_json::from_str(&response)
                .unwrap_or_else(|err| panic!("bad response: {err}: {response}"));
            let ResponseResult::AgentInfo { agent } = success.result else {
                panic!("expected agent info: {response}");
            };
            agent
        };

        report(&mut app, AgentState::Blocked, Some(summary.clone()));
        let blocked = get(&mut app, "reviewer");
        assert_eq!(blocked.agent_status, AgentStatus::Blocked);
        assert_eq!(blocked.blocked_summary, Some(summary.clone()));

        let response = app.handle_agent_list("list".into());
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentList { agents } = success.result else {
            panic!("expected agent list: {response}");
        };
        assert_eq!(agents.len(), 1);
        assert_eq!(agents[0].blocked_summary, Some(summary.clone()));

        // The wire JSON carries the summary, not only the internal state.
        let wire: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(
            wire["result"]["agents"][0]["blocked_summary"]["kind"],
            "permission_approval"
        );
        assert_eq!(
            wire["result"]["agents"][0]["blocked_summary"]["summary"],
            "Permission needed"
        );

        // A hook-reported blocker is summarized into the same output field.
        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .set_hook_authority(
                "plugin".into(),
                "agent".into(),
                AgentState::Blocked,
                Some("  Approval\r\n needed  ".into()),
                Some(1),
            );
        let hook_blocked = get(&mut app, &pane_target);
        assert_eq!(hook_blocked.agent_status, AgentStatus::Blocked);
        let hook_summary = hook_blocked.blocked_summary.unwrap();
        assert_eq!(hook_summary.kind, "reported_blocker");
        assert_eq!(hook_summary.summary.as_deref(), Some("Approval needed"));

        // Unblocking clears the summary from both outputs.
        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .set_hook_authority(
                "plugin".into(),
                "agent".into(),
                AgentState::Idle,
                None,
                Some(2),
            );
        report(&mut app, AgentState::Idle, None);
        assert_eq!(get(&mut app, &pane_target).blocked_summary, None);
        let response = app.handle_agent_list("list".into());
        let wire: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert!(wire["result"]["agents"][0].get("blocked_summary").is_none());
    }

    #[test]
    fn agent_cwd_metadata_and_start_handle_file_and_symlink_dir_cwds() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!(
            "herdr-agent-cwd-edge-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&base).unwrap();
        let file_cwd = base.join("regular-file");
        std::fs::write(&file_cwd, "not a directory").unwrap();

        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.cwd = file_cwd.clone();
        terminal.set_agent_name("reviewer".into());

        let pane = app.pane_metadata(0, pane_id).unwrap();
        assert_eq!(pane.cwd.as_deref(), Some(file_cwd.to_str().unwrap()));
        assert!(!pane.cwd_exists);
        let agent = app.agent_info(0, pane_id).unwrap();
        assert!(!agent.cwd_exists);

        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .clear_agent_name();
        let public_pane = app.public_pane_id(0, pane_id).unwrap();
        let started_at = std::time::Instant::now();
        let response = app.handle_agent_start(
            "start-file".into(),
            AgentStartParams {
                name: "worker".into(),
                kind: "pi".into(),
                pane_id: public_pane.clone(),
                args: Vec::new(),
                timeout_ms: Some(8000),
            },
        );
        assert!(started_at.elapsed() < Duration::from_secs(1));
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_cwd_missing");
        assert!(error.error.message.contains(file_cwd.to_str().unwrap()));

        #[cfg(unix)]
        {
            let real_dir = base.join("real-dir");
            std::fs::create_dir_all(&real_dir).unwrap();
            let link_dir = base.join("link-dir");
            std::os::unix::fs::symlink(&real_dir, &link_dir).unwrap();

            let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
            terminal.cwd = link_dir.clone();
            terminal.set_agent_name("reviewer".into());

            let pane = app.pane_metadata(0, pane_id).unwrap();
            assert_eq!(pane.cwd.as_deref(), Some(link_dir.to_str().unwrap()));
            assert!(pane.cwd_exists);
            let agent = app.agent_info(0, pane_id).unwrap();
            assert!(agent.cwd_exists);

            app.state
                .terminals
                .get_mut(&terminal_id)
                .unwrap()
                .clear_agent_name();
            let response = app.handle_agent_start(
                "start-link".into(),
                AgentStartParams {
                    name: "worker".into(),
                    kind: "pi".into(),
                    pane_id: public_pane,
                    args: Vec::new(),
                    timeout_ms: Some(8000),
                },
            );
            let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
            assert_eq!(
                error.error.code, "agent_pane_unavailable",
                "symlink cwd must pass the cwd check: {response}"
            );
        }

        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn agent_focus_marks_already_focused_done_agent_seen() {
        let mut app = app_with_agent();
        app.state.outer_terminal_focus = Some(false);

        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .set_detected_state(Some(Agent::Pi), AgentState::Idle);
        app.state.workspaces[0].tabs[0]
            .panes
            .get_mut(&pane_id)
            .unwrap()
            .seen = false;
        app.state.workspaces[0].tabs[0].layout.focus_pane(pane_id);

        let response = app.handle_agent_focus(
            "req".into(),
            AgentTarget {
                target: app.public_pane_id(0, pane_id).unwrap(),
                metadata_only: false,
            },
        );

        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected agent info response");
        };
        assert_eq!(agent.agent_status, AgentStatus::Idle);
    }

    #[test]
    fn agent_rename_does_not_replace_the_pane_label() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_manual_label("shell-pane".into());
        terminal.set_detected_state(Some(Agent::Pi), AgentState::Idle);
        let target = app.public_pane_id(0, pane_id).unwrap();

        for name in [Some("reviewer".to_string()), None] {
            let response = app.handle_agent_rename(
                "req".into(),
                AgentRenameParams {
                    target: target.clone(),
                    name,
                },
            );
            let success: SuccessResponse = serde_json::from_str(&response).unwrap();
            assert!(matches!(success.result, ResponseResult::AgentInfo { .. }));
            assert_eq!(
                app.state.terminals[&terminal_id].manual_label.as_deref(),
                Some("shell-pane")
            );
        }
    }

    fn pane_name_request(app: &mut App, target: &str, name: Option<&str>) -> serde_json::Value {
        agent_request(
            app,
            crate::api::schema::Method::AgentPaneName(AgentPaneNameParams {
                target: target.into(),
                name: name.map(str::to_owned),
            }),
        )
    }

    fn agent_request(app: &mut App, method: crate::api::schema::Method) -> serde_json::Value {
        let result = app.handle_api_request(crate::api::schema::Request {
            id: "req".into(),
            method,
        });
        serde_json::from_str(&result).unwrap()
    }

    #[test]
    fn pane_name_routes_to_the_new_agent_and_can_be_cleared_at_the_shell() {
        use crate::api::schema::Method;

        let mut app = app_with_agent();
        let pane = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].terminal_id(pane).unwrap().clone();
        let target = app.public_pane_id(0, pane).unwrap();
        let get = || {
            Method::AgentGet(AgentTarget {
                target: "coord".into(),
                metadata_only: true,
            })
        };
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_manual_label("display".into());
        terminal.set_detected_state(Some(Agent::Antigravity), AgentState::Working);
        terminal.set_agent_name("agy-run".into());

        let response = pane_name_request(&mut app, "agy-run", Some("coord"));
        assert_eq!(response["result"]["pane"]["label"], "display");
        let response = agent_request(&mut app, get());
        assert_eq!(response["result"]["agent"]["name"], "agy-run");
        assert_eq!(response["result"]["agent"]["pane_name"], "coord");
        assert_eq!(response["result"]["agent"]["agent"], "agy");

        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .set_detected_state(Some(Agent::Claude), AgentState::Idle);
        let response = agent_request(&mut app, get());
        assert_eq!(response["result"]["agent"]["pane_id"], target);
        assert_eq!(response["result"]["agent"]["name"], "coord");
        assert_eq!(response["result"]["agent"]["agent"], "claude");

        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .clear_agent_runtime_identity_after_respawn();
        let agents = agent_request(&mut app, Method::AgentList(Default::default()));
        assert_eq!(agents["result"]["agents"][0]["pane_name"], "coord");
        assert_eq!(
            agent_request(&mut app, get())["result"]["agent"]["agent_status"],
            "unknown"
        );
        let send = agent_request(
            &mut app,
            Method::AgentSendKeys(AgentSendKeysParams {
                target: "coord".into(),
                keys: vec!["enter".into()],
            }),
        );
        assert_eq!(send["error"]["code"], "agent_not_ready");

        let cleared = pane_name_request(&mut app, "coord", None);
        assert_eq!(cleared["result"]["pane"]["pane_id"], target);
        assert!(cleared["result"]["pane"].get("pane_name").is_none());
        assert_eq!(
            agent_request(&mut app, get())["error"]["code"],
            "agent_not_found"
        );
    }

    #[tokio::test]
    async fn pane_names_share_the_agent_namespace_without_reserving_the_owning_pane() {
        use crate::api::schema::Method;

        let mut app = app_with_agent();
        let second_tab = app.state.workspaces[0].test_add_tab(Some("second"));
        app.state.ensure_test_terminals();
        let first = app.state.workspaces[0].tabs[0].root_pane;
        let second = app.state.workspaces[0].tabs[second_tab].root_pane;
        let first_id = app.state.workspaces[0].terminal_id(first).unwrap().clone();
        let second_id = app.state.workspaces[0].terminal_id(second).unwrap().clone();
        let first_target = app.public_pane_id(0, first).unwrap();
        let second_target = app.public_pane_id(0, second).unwrap();
        let terminal = app.state.terminals.get_mut(&second_id).unwrap();
        terminal.set_detected_state(Some(Agent::Pi), AgentState::Idle);
        terminal.set_agent_name("worker".into());

        assert_eq!(
            pane_name_request(&mut app, &first_target, Some("worker"))["error"]["code"],
            "agent_name_taken"
        );
        assert_eq!(
            pane_name_request(&mut app, &first_target, Some("Bad name"))["error"]["code"],
            "invalid_agent_name"
        );
        assert_eq!(
            pane_name_request(&mut app, &first_target, Some("coord"))["result"]["pane"]
                ["pane_name"],
            "coord"
        );
        assert_eq!(
            pane_name_request(&mut app, &second_target, Some("coord"))["error"]["code"],
            "agent_name_taken"
        );
        let rename = agent_request(
            &mut app,
            Method::AgentRename(AgentRenameParams {
                target: "worker".into(),
                name: Some("coord".into()),
            }),
        );
        assert_eq!(rename["error"]["code"], "agent_name_taken");
        assert_eq!(
            app.state.terminals[&second_id].agent_name.as_deref(),
            Some("worker")
        );

        let start = |pane_id: String| {
            Method::AgentStart(AgentStartParams {
                name: "coord".into(),
                kind: "pi".into(),
                pane_id,
                args: Vec::new(),
                timeout_ms: None,
            })
        };
        app.state
            .terminals
            .get_mut(&second_id)
            .unwrap()
            .clear_agent_runtime_identity_after_respawn();
        assert_eq!(
            agent_request(&mut app, start(second_target))["error"]["code"],
            "agent_name_taken"
        );

        app.state.terminals.get_mut(&first_id).unwrap().cwd = std::env::current_dir().unwrap();
        let (runtime, _input) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.terminal_runtimes.insert(first_id, runtime);
        let started = agent_request(&mut app, start(first_target.clone()));
        assert_eq!(started["result"]["agent"]["name"], "coord", "{started}");
        assert_eq!(started["result"]["agent"]["launch_pending"], true);
        assert_eq!(app.resolve_agent_target("coord").unwrap().pane_id, first);
        assert_eq!(
            agent_request(&mut app, start(first_target))["error"]["code"],
            "agent_name_taken"
        );
        app.state.assert_invariants_for_test();
    }

    #[tokio::test]
    async fn agent_new_sends_exact_vibe_clear_through_prompt_submission() {
        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::Vibe), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);
        let response = run_deferred_agent_new(
            &mut app,
            "req",
            crate::api::schema::AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: None,
                dispatch_context: None,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentPrompted { agent } = success.result else {
            panic!("expected prompt submission response");
        };
        assert_eq!(agent.agent.as_deref(), Some("vibe"));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"/clear"));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"\r"));
        assert!(rx.try_recv().is_err());

        let pane_id = app.public_pane_id(0, pane_id).unwrap();
        let report = app.handle_pane_report_agent_session(
            "report".into(),
            crate::api::schema::PaneReportAgentSessionParams {
                pane_id: pane_id.clone(),
                source: "mistral-vibe".into(),
                agent: "vibe".into(),
                seq: Some(1),
                agent_session_id: Some("session-after-clear".into()),
                agent_session_path: None,
                session_start_source: Some("clear".into()),
                resume_argv: None,
            },
        );
        let _: SuccessResponse = serde_json::from_str(&report).unwrap();
        let response = app.handle_agent_get(
            "get".into(),
            crate::api::schema::AgentTarget {
                target: "reviewer".into(),
                metadata_only: false,
            },
        );
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected agent info after session report");
        };
        assert_eq!(agent.agent_status, AgentStatus::Idle);
        assert_eq!(
            (
                agent.terminal_id.as_str(),
                agent.pane_id.as_str(),
                agent.name.as_deref(),
                agent.session_id()
            ),
            (
                terminal_id.as_str(),
                pane_id.as_str(),
                Some("reviewer"),
                Some("session-after-clear")
            ),
        );
    }

    #[test]
    fn agent_new_validation_preserves_app_snapshot_and_deadline() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut app = app_with_agent();
            let pane_id = app.state.workspaces[0].tabs[0].root_pane;
            let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
                .attached_terminal_id
                .clone();
            let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
            terminal.set_agent_name("reviewer".into());
            terminal.set_detected_state(Some(Agent::Vibe), AgentState::Idle);
            let (runtime, _rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
            app.state.insert_test_runtime(pane_id, runtime);
            let before = app.agent_info(0, pane_id).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            let context = crate::api::schema::AgentNewDispatchContext {
                expected_terminal_id: before.terminal_id.clone(),
                expected_pane_id: before.pane_id.clone(),
                deadline: Some(deadline),
            };
            let params = agent_new_prompt_params(crate::api::schema::AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: Some(30_000),
                dispatch_context: None,
            });
            let validated = app
                .validate_agent_prompt("req".into(), &params, true, Some(&context))
                .unwrap();
            assert_eq!(validated.agent, before);
            assert_eq!(validated.text, "/clear");
            assert_eq!(validated.submission_deadline, Some(deadline));
        });
    }

    #[tokio::test]
    async fn agent_new_refuses_invalid_targets_before_writing() {
        for (agent_kind, state, target, timeout_ms, expected_code) in [
            (
                Some(Agent::Vibe),
                AgentState::Working,
                "reviewer",
                None,
                "agent_working",
            ),
            (
                Some(Agent::Vibe),
                AgentState::Blocked,
                "reviewer",
                None,
                "agent_blocked",
            ),
            (
                Some(Agent::Vibe),
                AgentState::Unknown,
                "reviewer",
                None,
                "agent_not_ready",
            ),
            (
                Some(Agent::Claude),
                AgentState::Idle,
                "reviewer",
                None,
                "unsupported_agent_kind",
            ),
            (
                Some(Agent::Vibe),
                AgentState::Idle,
                "reviewer",
                Some(0),
                "invalid_agent_timeout",
            ),
            (
                None,
                AgentState::Unknown,
                "missing",
                None,
                "agent_not_found",
            ),
        ] {
            let mut app = app_with_agent();
            let pane_id = app.state.workspaces[0].tabs[0].root_pane;
            let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
                .attached_terminal_id
                .clone();
            let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
            if target == "reviewer" {
                terminal.set_agent_name("reviewer".into());
            }
            terminal.set_detected_state(agent_kind, state);
            let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
            app.state.insert_test_runtime(pane_id, runtime);
            let response = run_deferred_agent_new(
                &mut app,
                "req",
                crate::api::schema::AgentNewParams {
                    target: target.into(),
                    timeout_ms,
                    dispatch_context: None,
                },
            );
            let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
            assert_eq!(error.error.code, expected_code);
            assert!(
                rx.try_recv().is_err(),
                "rejected target received terminal input"
            );
        }

        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.set_agent_name("reviewer".into());
        terminal.set_detected_state(Some(Agent::Vibe), AgentState::Idle);
        let (runtime, mut rx) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime);
        let before = app.agent_info(0, pane_id).unwrap();
        let expired = crate::api::schema::AgentNewParams {
            target: "reviewer".into(),
            timeout_ms: None,
            dispatch_context: Some(crate::api::schema::AgentNewDispatchContext {
                expected_terminal_id: before.terminal_id,
                expected_pane_id: before.pane_id,
                deadline: Some(std::time::Instant::now() - Duration::from_millis(1)),
            }),
        };
        let response = run_deferred_agent_new(&mut app, "expired", expired);
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_new_not_submitted");
        assert!(
            rx.try_recv().is_err(),
            "expired request received terminal input"
        );

        let mut app = app_with_agent();
        let pane_id = app.state.workspaces[0].tabs[0].root_pane;
        let terminal_id_a = app.state.workspaces[0].tabs[0].panes[&pane_id]
            .attached_terminal_id
            .clone();
        let terminal_a = app.state.terminals.get_mut(&terminal_id_a).unwrap();
        terminal_a.set_agent_name("reviewer".into());
        terminal_a.set_detected_state(Some(Agent::Vibe), AgentState::Idle);
        let before = app.agent_info(0, pane_id).unwrap();
        let (runtime_a, mut rx_a) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime_a);

        let terminal_id_b = crate::terminal::TerminalId::alloc();
        let mut terminal_b =
            crate::terminal::TerminalState::new(terminal_id_b.clone(), std::env::temp_dir());
        terminal_b.set_agent_name("reviewer".into());
        terminal_b.set_detected_state(Some(Agent::Vibe), AgentState::Idle);
        app.state
            .terminals
            .insert(terminal_id_b.clone(), terminal_b);
        app.state.workspaces[0].tabs[0]
            .panes
            .get_mut(&pane_id)
            .unwrap()
            .attached_terminal_id = terminal_id_b;
        let (runtime_b, mut rx_b) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane_id, runtime_b);

        let retargeted = crate::api::schema::AgentNewParams {
            target: "reviewer".into(),
            timeout_ms: None,
            dispatch_context: Some(crate::api::schema::AgentNewDispatchContext {
                expected_terminal_id: before.terminal_id,
                expected_pane_id: before.pane_id,
                deadline: None,
            }),
        };
        let response = run_deferred_agent_new(&mut app, "retargeted", retargeted);
        let error: crate::api::schema::ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_not_running");
        assert!(rx_a.try_recv().is_err(), "old pane runtime received input");
        assert!(rx_b.try_recv().is_err(), "retargeted pane received input");
    }

    fn run_deferred_agent_new(
        app: &mut App,
        id: &str,
        mut params: crate::api::schema::AgentNewParams,
    ) -> String {
        if params.dispatch_context.is_none() {
            if let Ok(resolved) = app.resolve_agent_target(&params.target) {
                if let Some(before) = app.agent_info(resolved.ws_idx, resolved.pane_id) {
                    params.dispatch_context = Some(crate::api::schema::AgentNewDispatchContext {
                        expected_terminal_id: before.terminal_id,
                        expected_pane_id: before.pane_id,
                        deadline: params.timeout_ms.and_then(|timeout_ms| {
                            std::time::Instant::now().checked_add(Duration::from_millis(timeout_ms))
                        }),
                    });
                }
            }
        }
        let (respond_to, response_rx) = std::sync::mpsc::channel();
        assert!(app.handle_deferred_agent_api_request(
            crate::api::schema::Request {
                id: id.into(),
                method: crate::api::schema::Method::AgentNew(params)
            },
            respond_to
        ));
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("agent new responds after submission or refusal")
    }
}

use std::time::{Duration, Instant};

use bytes::Bytes;

use super::{terminal_targets::TerminalTargetError, App};
use crate::api::schema::{AgentRestartParams, AgentStartParams};
use crate::terminal::valid_agent_name;

const DEFAULT_AGENT_START_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const MAX_AGENT_START_TIMEOUT: Duration = Duration::from_secs(300);
pub(crate) const AGENT_START_SETTLE_DELAY: Duration = Duration::from_secs(3);
const AGENT_RESTART_STOP_GRACE: Duration = Duration::from_secs(2);
const AGENT_RESTART_KILL_GRACE: Duration = Duration::from_secs(1);
const INVALID_AGENT_TIMEOUT_MESSAGE: &str =
    "agent start timeout must be greater than 3000ms and at most 300000ms";
const INVALID_AGENT_NAME_MESSAGE: &str = "agent name must start with a lowercase letter and contain only lowercase letters, digits, '-' or '_' (1-32 characters)";

impl App {
    pub(super) fn collect_agent_infos(&self) -> Vec<crate::api::schema::AgentInfo> {
        self.state
            .workspaces
            .iter()
            .enumerate()
            .flat_map(|(ws_idx, ws)| {
                ws.tabs.iter().flat_map(move |tab| {
                    tab.layout
                        .pane_ids()
                        .into_iter()
                        .filter_map(move |pane_id| self.agent_info(ws_idx, pane_id))
                })
            })
            .collect()
    }

    pub(super) fn reconcile_managed_agent_target(&mut self, target: &str) {
        let Ok(resolved) = self.resolve_agent_target(target) else {
            return;
        };
        let Some(terminal_id) = self
            .state
            .workspaces
            .get(resolved.ws_idx)
            .and_then(|workspace| workspace.terminal_id(resolved.pane_id))
            .cloned()
        else {
            return;
        };
        let changed = self
            .state
            .terminals
            .get_mut(&terminal_id)
            .is_some_and(|terminal| terminal.reconcile_managed_agent_at(Instant::now(), false));
        if changed {
            self.state.mark_session_dirty();
            self.schedule_session_save();
            self.emit_pane_updated(resolved.ws_idx, resolved.pane_id);
        }
    }

    pub(super) fn agent_info_for_target(
        &self,
        target: &str,
        include_busy_children: bool,
    ) -> Result<crate::api::schema::AgentInfo, TerminalTargetError> {
        let resolved = self.resolve_agent_target(target)?;
        let mut agent = self
            .agent_info(resolved.ws_idx, resolved.pane_id)
            .ok_or_else(|| TerminalTargetError::NotFound {
                target: target.to_string(),
            })?;
        if include_busy_children {
            agent.busy_children = self.agent_busy_children(resolved.ws_idx, resolved.pane_id);
        }
        Ok(agent)
    }

    pub(super) fn focus_agent_target(
        &mut self,
        target: &str,
    ) -> Result<crate::api::schema::AgentInfo, TerminalTargetError> {
        let resolved = self.resolve_agent_target(target)?;
        self.state
            .focus_pane_in_workspace(resolved.ws_idx, resolved.pane_id);
        self.state.mark_active_tab_seen();
        self.state.mode = crate::app::Mode::Terminal;
        self.agent_info(resolved.ws_idx, resolved.pane_id)
            .ok_or_else(|| TerminalTargetError::NotFound {
                target: target.to_string(),
            })
    }

    pub(super) fn rename_agent_target(
        &mut self,
        target: &str,
        name: Option<String>,
    ) -> Result<crate::api::schema::AgentInfo, AgentRenameError> {
        let resolved = self
            .resolve_agent_target(target)
            .map_err(AgentRenameError::Target)?;
        let normalized_name = match name {
            Some(name) if valid_agent_name(&name) => Some(name),
            Some(_) => return Err(AgentRenameError::InvalidName),
            None => None,
        };

        if let Some(name) = normalized_name.as_deref() {
            let conflicts = self.agent_name_conflicts(name, &resolved.terminal_id);
            if !conflicts.is_empty() {
                return Err(AgentRenameError::DuplicateName {
                    name: name.to_string(),
                    candidates: conflicts,
                });
            }
        }

        let Some(terminal) = self.state.terminals.get_mut(resolved.terminal_id.as_str()) else {
            return Err(AgentRenameError::Target(TerminalTargetError::NotFound {
                target: target.to_string(),
            }));
        };
        if terminal.managed_agent_launch_pending() {
            return Err(AgentRenameError::PendingLaunch);
        }
        if terminal.effective_agent_label().is_none() {
            return Err(AgentRenameError::NotAgent);
        }
        match normalized_name {
            Some(name) => terminal.set_agent_name(name),
            None => terminal.clear_agent_name(),
        }
        self.state.mark_session_dirty();
        self.schedule_session_save();
        self.emit_pane_updated(resolved.ws_idx, resolved.pane_id);
        self.agent_info(resolved.ws_idx, resolved.pane_id)
            .ok_or_else(|| {
                AgentRenameError::Target(TerminalTargetError::NotFound {
                    target: target.to_string(),
                })
            })
    }

    pub(super) fn set_pane_name(
        &mut self,
        target: &str,
        name: Option<String>,
    ) -> Result<crate::api::schema::PaneInfo, AgentRenameError> {
        let not_found = || {
            AgentRenameError::Target(TerminalTargetError::NotFound {
                target: target.into(),
            })
        };
        let (ws_idx, pane_id) = if let Some(pane) = self.parse_current_public_pane_id(target) {
            pane
        } else {
            let resolved = self
                .resolve_agent_target(target)
                .map_err(AgentRenameError::Target)?;
            (resolved.ws_idx, resolved.pane_id)
        };
        let terminal_id = self.state.workspaces[ws_idx]
            .terminal_id(pane_id)
            .ok_or_else(not_found)?;
        if let Some(name) = name.as_deref() {
            if !valid_agent_name(name) {
                return Err(AgentRenameError::InvalidName);
            }
            let candidates = self.agent_name_conflicts(name, terminal_id.as_str());
            if !candidates.is_empty() {
                return Err(AgentRenameError::DuplicateName {
                    name: name.into(),
                    candidates,
                });
            }
        }

        let terminal = self
            .state
            .terminals
            .get_mut(terminal_id)
            .ok_or_else(not_found)?;
        if terminal.pane_name != name {
            terminal.pane_name = name;
            self.state.mark_session_dirty();
            self.schedule_session_save();
            self.emit_pane_updated(ws_idx, pane_id);
        }
        self.pane_info(ws_idx, pane_id).ok_or_else(not_found)
    }

    pub(super) fn start_agent(
        &mut self,
        params: AgentStartParams,
    ) -> Result<(crate::api::schema::AgentInfo, Vec<String>), AgentStartError> {
        let name = params.name;
        if !valid_agent_name(&name) {
            return Err(AgentStartError::InvalidName);
        }
        let Some(kind) = crate::detect::parse_agent_label(&params.kind) else {
            return Err(AgentStartError::UnsupportedKind(params.kind));
        };
        if params
            .args
            .iter()
            .any(|arg| arg.chars().any(char::is_control))
        {
            return Err(AgentStartError::InvalidArgument);
        }
        let persisted_agent_session =
            crate::agent_resume::persisted_session_from_launch_args(kind, &params.args);
        let target =
            self.parse_current_public_pane_id(&params.pane_id)
                .and_then(|(ws_idx, pane_id)| {
                    let terminal_id = self.state.workspaces[ws_idx].terminal_id(pane_id)?;
                    Some((ws_idx, pane_id, terminal_id))
                });
        let except_terminal_id = target
            .and_then(|(_, _, id)| self.state.terminals.get(id))
            .filter(|terminal| terminal.agent_name.as_deref() != Some(name.as_str()))
            .map_or("", |terminal| terminal.id.as_str());
        let conflicts = self.agent_name_conflicts(&name, except_terminal_id);
        if !conflicts.is_empty() {
            return Err(AgentStartError::DuplicateName {
                name,
                candidates: conflicts,
            });
        }

        let Some((ws_idx, pane_id, terminal_id)) = target else {
            return Err(AgentStartError::TargetNotFound(params.pane_id));
        };
        let terminal_id = terminal_id.clone();
        let terminal = self
            .state
            .terminals
            .get(&terminal_id)
            .ok_or_else(|| AgentStartError::TargetNotFound(params.pane_id.clone()))?;
        if terminal.is_agent_terminal() || terminal.managed_agent_kind().is_some() {
            return Err(AgentStartError::TargetBusy(params.pane_id));
        }
        let cwd = self
            .pane_cwd(ws_idx, pane_id)
            .or_else(|| {
                self.state
                    .terminals
                    .get(&terminal_id)
                    .map(|terminal| terminal.cwd.clone())
            })
            .ok_or_else(|| AgentStartError::TargetUnavailable(params.pane_id.clone()))?;
        if !cwd.is_dir() {
            return Err(AgentStartError::CwdMissing {
                pane: params.pane_id,
                cwd: cwd.display().to_string(),
            });
        }
        let runtime = self
            .terminal_runtimes
            .get(&terminal_id)
            .ok_or_else(|| AgentStartError::TargetUnavailable(params.pane_id.clone()))?;
        let shell_name = available_shell_name(runtime)
            .ok_or_else(|| AgentStartError::TargetBusy(params.pane_id.clone()))?;

        let mut argv = vec![crate::detect::interactive_agent_executable(kind).to_string()];
        argv.extend(params.args);
        let command = crate::platform::interactive_shell_command(&argv, &shell_name)
            .ok_or(AgentStartError::InvalidArgument)?;
        let bytes = crate::app::api_helpers::encode_api_submission(runtime, &command);
        let timeout = Duration::from_millis(
            params
                .timeout_ms
                .unwrap_or(DEFAULT_AGENT_START_TIMEOUT.as_millis() as u64),
        );
        if timeout <= AGENT_START_SETTLE_DELAY || timeout > MAX_AGENT_START_TIMEOUT {
            return Err(AgentStartError::InvalidTimeout);
        }

        runtime
            .validate_input_submission(&bytes)
            .map_err(|err| AgentStartError::InputFailed(err.to_string()))?;

        let now = Instant::now();
        let terminal = self
            .state
            .terminals
            .get_mut(&terminal_id)
            .ok_or_else(|| AgentStartError::TargetUnavailable(params.pane_id.clone()))?;
        terminal.begin_managed_agent(name.clone(), kind, now, AGENT_START_SETTLE_DELAY, timeout);
        if let Err(err) = runtime.try_submit_agent_launch(Bytes::from(bytes)) {
            terminal.clear_agent_name();
            return Err(AgentStartError::InputFailed(err.to_string()));
        }
        terminal.set_launch_argv(argv.clone());
        if let Some(session) = persisted_agent_session {
            terminal.set_managed_agent_launch_session(session);
        }
        self.state.mark_session_dirty();
        self.schedule_session_save();

        let agent = self
            .agent_info(ws_idx, pane_id)
            .ok_or(AgentStartError::TargetUnavailable(params.pane_id))?;
        Ok((agent, argv))
    }

    pub(super) fn restart_agent(
        &mut self,
        params: AgentRestartParams,
    ) -> Result<(crate::api::schema::AgentInfo, Vec<String>), AgentRestartError> {
        if params
            .args
            .iter()
            .any(|arg| arg.chars().any(char::is_control))
        {
            return Err(AgentRestartError::InvalidArgument);
        }
        let timeout = Duration::from_millis(
            params
                .timeout_ms
                .unwrap_or(DEFAULT_AGENT_START_TIMEOUT.as_millis() as u64),
        );
        if timeout <= AGENT_START_SETTLE_DELAY || timeout > MAX_AGENT_START_TIMEOUT {
            return Err(AgentRestartError::InvalidTimeout);
        }
        let Some((ws_idx, pane_id)) = self.parse_pane_id(&params.pane_id) else {
            return Err(AgentRestartError::TargetNotFound(params.pane_id));
        };
        let Some(terminal_id) = self
            .state
            .workspaces
            .get(ws_idx)
            .and_then(|workspace| workspace.terminal_id(pane_id))
            .cloned()
        else {
            return Err(AgentRestartError::TargetNotFound(params.pane_id));
        };
        let Some(terminal) = self.state.terminals.get(&terminal_id) else {
            return Err(AgentRestartError::TargetNotFound(params.pane_id));
        };
        if terminal.managed_agent_launch_pending() {
            return Err(AgentRestartError::LaunchPending);
        }
        let known_agent = terminal
            .managed_agent_kind()
            .or_else(|| terminal.effective_known_agent());
        let terminal_cwd = terminal.cwd.clone();
        let Some(runtime) = self.terminal_runtimes.get(&terminal_id) else {
            return Err(AgentRestartError::TargetUnavailable(params.pane_id));
        };
        let child_pid = runtime.child_pid();
        let saved_argv = terminal
            .launch_argv
            .as_ref()
            .filter(|argv| !argv.is_empty());
        let kind = known_agent
            .or_else(|| {
                saved_argv
                    .and_then(|argv| argv.first())
                    .and_then(|program| crate::detect::parse_agent_label(program))
            })
            .ok_or(AgentRestartError::NotAgent)?;
        let executable = crate::detect::interactive_agent_executable(kind);
        let (launch_argv, argv, launch_session, reported_resume) = if params.args.is_empty() {
            let saved_argv = saved_argv
                .cloned()
                .map(|argv| crate::detect::normalize_agent_launch_argv(argv, kind));
            let mut launch_argv = saved_argv
                .or_else(|| {
                    let job = crate::detect::foreground_job(child_pid?)?;
                    crate::detect::launch_argv_from_foreground_job(&job, kind)
                })
                .unwrap_or_else(|| vec![executable.to_string()]);
            crate::agent_resume::strip_launch_session_args(kind, &mut launch_argv);

            let current_native_resume = terminal
                .current_agent_session()
                .filter(|(_, agent, _)| crate::detect::parse_agent_label(agent) == Some(kind))
                .and_then(|(source, agent, session_ref)| {
                    let plan = crate::agent_resume::plan(source, agent, session_ref)?;
                    let session = crate::agent_resume::PersistedAgentSession {
                        source: source.to_string(),
                        agent: agent.to_string(),
                        session_ref: session_ref.clone(),
                    };
                    Some((plan.argv, session))
                });
            if let Some((resume, session)) = current_native_resume {
                let argv =
                    crate::agent_resume::merge_native_restart_argv(kind, &launch_argv, resume);
                (launch_argv, argv, Some(session), None)
            } else if let Some((argv, resume)) = terminal
                .reported_resume()
                .filter(|resume| crate::detect::parse_agent_label(&resume.agent) == Some(kind))
                .and_then(|resume| {
                    Some((resume.merge_for_restart(&mut launch_argv)?, resume.clone()))
                })
            {
                (launch_argv, argv, None, Some(resume))
            } else {
                let argv = launch_argv.clone();
                (launch_argv, argv, None, None)
            }
        } else {
            let program = known_agent
                .map(|_| executable.to_string())
                .or_else(|| saved_argv.and_then(|argv| argv.first().cloned()))
                .ok_or(AgentRestartError::NotAgent)?;
            let launch_session =
                crate::agent_resume::persisted_session_from_launch_args(kind, &params.args);
            let argv: Vec<_> = std::iter::once(program).chain(params.args).collect();
            (argv.clone(), argv, launch_session, None)
        };

        let shell_pid = child_pid.filter(|pid| pane_root_is_shell(*pid));
        let respawn_shell_on_exit = if let Some(shell_pid) = shell_pid {
            let shell_name = wait_for_shell_prompt_for_restart(shell_pid)?;
            let command = crate::platform::interactive_shell_command(&argv, &shell_name)
                .ok_or(AgentRestartError::InvalidArgument)?;
            let runtime = self
                .terminal_runtimes
                .get(&terminal_id)
                .ok_or_else(|| AgentRestartError::TargetUnavailable(params.pane_id.clone()))?;
            let bytes = crate::app::api_helpers::encode_api_submission(runtime, &command);
            runtime
                .validate_input_submission(&bytes)
                .map_err(|err| AgentRestartError::InputFailed(err.to_string()))?;
            runtime
                .try_submit_agent_launch(Bytes::from(bytes))
                .map_err(|err| AgentRestartError::InputFailed(err.to_string()))?;
            false
        } else {
            let (rows, cols) = runtime.current_size();
            let cwd = runtime
                .cwd()
                .filter(|cwd| cwd.is_dir())
                .unwrap_or(terminal_cwd);
            let launch_env = self
                .pane_launch_env(ws_idx, pane_id, Vec::new())
                .ok_or_else(|| AgentRestartError::TargetUnavailable(params.pane_id.clone()))?;
            let new_runtime = crate::terminal::TerminalRuntime::spawn_argv_command(
                pane_id,
                rows,
                cols,
                cwd,
                &argv,
                &launch_env,
                crate::pane::AgentDetection::Enabled,
                self.state.pane_scrollback_limit_bytes,
                self.state.host_terminal_theme,
                self.pane_host_terminal_appearance(),
                self.event_tx.clone(),
                self.render_notify.clone(),
                self.render_dirty.clone(),
            )
            .map_err(|err| {
                AgentRestartError::InputFailed(format!("failed to launch agent: {err}"))
            })?;
            if let Some(old) = self.terminal_runtimes.remove(&terminal_id) {
                self.pending_restart_runtime_exits
                    .insert(old.runtime_id().clone());
                old.shutdown();
            }
            self.terminal_runtimes
                .insert(terminal_id.clone(), new_runtime);
            true
        };

        if let Some(terminal) = self.state.terminals.get_mut(&terminal_id) {
            terminal.begin_agent_restart(
                kind,
                Instant::now(),
                AGENT_START_SETTLE_DELAY,
                timeout,
                respawn_shell_on_exit,
            );
            terminal.set_launch_argv(launch_argv);
            if let Some(session) = launch_session {
                terminal.set_managed_agent_launch_session(session);
            }
            if let Some(resume) = reported_resume {
                terminal.restore_reported_resume(resume);
            }
        }
        if let (Some(terminal), Some(runtime)) = (
            self.state.terminals.get(&terminal_id),
            self.terminal_runtimes.get(&terminal_id),
        ) {
            runtime.sync_detection_authority(terminal);
        }
        self.state.mark_session_dirty();
        self.schedule_session_save();
        self.emit_pane_updated(ws_idx, pane_id);
        let agent = self
            .agent_info(ws_idx, pane_id)
            .ok_or(AgentRestartError::TargetUnavailable(params.pane_id))?;
        Ok((agent, argv))
    }

    pub(super) fn agent_restart_error_body(
        &self,
        err: AgentRestartError,
    ) -> crate::api::schema::ErrorBody {
        match err {
            AgentRestartError::InvalidArgument => crate::api::schema::ErrorBody {
                code: "invalid_agent_argument".into(),
                message: "agent arguments cannot be encoded safely for the target shell".into(),
            },
            AgentRestartError::InvalidTimeout => crate::api::schema::ErrorBody {
                code: "invalid_agent_timeout".into(),
                message: INVALID_AGENT_TIMEOUT_MESSAGE.into(),
            },
            AgentRestartError::TargetNotFound(target) => crate::api::schema::ErrorBody {
                code: "agent_pane_not_found".into(),
                message: format!("agent target pane {target} not found"),
            },
            AgentRestartError::TargetUnavailable(target) => crate::api::schema::ErrorBody {
                code: "agent_pane_unavailable".into(),
                message: format!("agent target pane {target} has no live terminal"),
            },
            AgentRestartError::NotAgent => crate::api::schema::ErrorBody {
                code: "agent_not_found".into(),
                message: "agent target pane does not currently host an agent".into(),
            },
            AgentRestartError::LaunchPending => crate::api::schema::ErrorBody {
                code: "agent_launch_pending".into(),
                message: "agent cannot restart while startup is pending".into(),
            },
            AgentRestartError::TerminateFailed(message)
            | AgentRestartError::InputFailed(message) => crate::api::schema::ErrorBody {
                code: "agent_restart_failed".into(),
                message,
            },
        }
    }

    pub(super) fn agent_start_error_body(
        &self,
        err: AgentStartError,
    ) -> crate::api::schema::ErrorBody {
        match err {
            AgentStartError::InvalidName => crate::api::schema::ErrorBody {
                code: "invalid_agent_name".into(),
                message: INVALID_AGENT_NAME_MESSAGE.into(),
            },
            AgentStartError::UnsupportedKind(kind) => crate::api::schema::ErrorBody {
                code: "unsupported_agent_kind".into(),
                message: format!("unsupported interactive agent kind {kind}"),
            },
            AgentStartError::InvalidArgument => crate::api::schema::ErrorBody {
                code: "invalid_agent_argument".into(),
                message: "agent arguments cannot be encoded safely for the target shell".into(),
            },
            AgentStartError::InvalidTimeout => crate::api::schema::ErrorBody {
                code: "invalid_agent_timeout".into(),
                message: INVALID_AGENT_TIMEOUT_MESSAGE.into(),
            },
            AgentStartError::TargetNotFound(target) => crate::api::schema::ErrorBody {
                code: "agent_pane_not_found".into(),
                message: format!("agent target pane {target} not found"),
            },
            AgentStartError::TargetBusy(target) => crate::api::schema::ErrorBody {
                code: "agent_pane_busy".into(),
                message: format!("agent target pane {target} is not an available shell"),
            },
            AgentStartError::TargetUnavailable(target) => crate::api::schema::ErrorBody {
                code: "agent_pane_unavailable".into(),
                message: format!("agent target pane {target} has no live terminal"),
            },
            AgentStartError::CwdMissing { pane, cwd } => crate::api::schema::ErrorBody {
                code: "agent_cwd_missing".into(),
                message: format!(
                    "agent target pane {pane} cwd {cwd} does not exist; restore the directory or start the agent in a pane with an existing working directory"
                ),
            },
            AgentStartError::InputFailed(message) => crate::api::schema::ErrorBody {
                code: "agent_start_input_failed".into(),
                message,
            },
            AgentStartError::DuplicateName { name, candidates } => crate::api::schema::ErrorBody {
                code: "agent_name_taken".into(),
                message: format!(
                    "agent name {name} is already used; candidates: {}",
                    candidates
                        .into_iter()
                        .map(|candidate| format!(
                            "terminal_id={} pane_id={} workspace_id={} tab_id={} cwd={} status={:?}",
                            candidate.terminal_id,
                            candidate.pane_id,
                            candidate.workspace_id,
                            candidate.tab_id,
                            candidate.cwd.unwrap_or_else(|| "unknown".into()),
                            candidate.agent_status,
                        ))
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
            },
        }
    }

    pub(super) fn agent_target_error_body(
        &self,
        err: TerminalTargetError,
    ) -> crate::api::schema::ErrorBody {
        match err {
            TerminalTargetError::NotFound { target } => crate::api::schema::ErrorBody {
                code: "agent_not_found".into(),
                message: format!("agent target {target} not found"),
            },
            TerminalTargetError::Ambiguous { target, candidates } => {
                crate::api::schema::ErrorBody {
                    code: "agent_target_ambiguous".into(),
                    message: format!(
                        "agent target {target} is ambiguous; candidates: {}",
                        candidates
                            .into_iter()
                            .map(|candidate| format!(
                                "terminal_id={} pane_id={} workspace_id={} tab_id={} cwd={} status={:?}",
                                candidate.terminal_id,
                                candidate.pane_id,
                                candidate.workspace_id,
                                candidate.tab_id,
                                candidate.cwd.unwrap_or_else(|| "unknown".into()),
                                candidate.agent_status,
                            ))
                            .collect::<Vec<_>>()
                            .join("; ")
                    ),
                }
            }
        }
    }

    pub(super) fn agent_rename_error_body(
        &self,
        err: AgentRenameError,
    ) -> crate::api::schema::ErrorBody {
        match err {
            AgentRenameError::Target(err) => self.agent_target_error_body(err),
            AgentRenameError::InvalidName => crate::api::schema::ErrorBody {
                code: "invalid_agent_name".into(),
                message: INVALID_AGENT_NAME_MESSAGE.into(),
            },
            AgentRenameError::NotAgent => crate::api::schema::ErrorBody {
                code: "agent_not_found".into(),
                message: "agent target does not currently host an agent".into(),
            },
            AgentRenameError::PendingLaunch => crate::api::schema::ErrorBody {
                code: "agent_launch_pending".into(),
                message: "agent name cannot change while startup is pending".into(),
            },
            AgentRenameError::DuplicateName { name, candidates } => crate::api::schema::ErrorBody {
                code: "agent_name_taken".into(),
                message: format!(
                    "agent name {name} is already used; candidates: {}",
                    candidates
                        .into_iter()
                        .map(|candidate| format!(
                            "terminal_id={} pane_id={} workspace_id={} tab_id={} cwd={} status={:?}",
                            candidate.terminal_id,
                            candidate.pane_id,
                            candidate.workspace_id,
                            candidate.tab_id,
                            candidate.cwd.unwrap_or_else(|| "unknown".into()),
                            candidate.agent_status,
                        ))
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
            },
        }
    }

    pub(super) fn agent_info(
        &self,
        ws_idx: usize,
        pane_id: crate::layout::PaneId,
    ) -> Option<crate::api::schema::AgentInfo> {
        let ws = self.state.workspaces.get(ws_idx)?;
        let pane_state = ws.pane_state(pane_id)?;
        let terminal = self.state.terminals.get(&pane_state.attached_terminal_id)?;
        if !terminal.is_agent_terminal() && terminal.pane_name.is_none() {
            return None;
        }
        let pane = self.pane_metadata(ws_idx, pane_id)?;
        Some(crate::api::schema::AgentInfo {
            terminal_id: pane.terminal_id,
            name: terminal
                .agent_name
                .clone()
                .or_else(|| pane.pane_name.clone()),
            pane_name: pane.pane_name,
            agent: pane.agent,
            telemetry: pane.telemetry,
            title: pane.title,
            terminal_title: pane.terminal_title,
            terminal_title_stripped: pane.terminal_title_stripped,
            display_agent: pane.display_agent,
            agent_status: pane.agent_status,
            blocked_summary: pane.blocked_summary,
            screen_detection_skipped: terminal.full_lifecycle_hook_authority_active(),
            state_labels: pane.state_labels,
            tokens: pane.tokens,
            pinned: pane.pinned,
            agent_session: pane.agent_session,
            workspace_id: pane.workspace_id,
            tab_id: pane.tab_id,
            pane_id: pane.pane_id,
            focused: pane.focused,
            launch_pending: terminal.managed_agent_launch_pending(),
            interactive_ready: terminal.managed_agent_interactive_ready(),
            state_change_seq: terminal.last_agent_state_change_seq.unwrap_or(0),
            completion_seq: terminal.last_agent_completion_seq,
            cwd: pane.cwd,
            cwd_exists: pane.cwd_exists,
            foreground_cwd: pane.foreground_cwd,
            busy_children: None,
            revision: pane.revision,
            last_state_change_at: terminal.last_agent_state_change_at,
        })
    }

    fn agent_name_conflicts(
        &self,
        name: &str,
        except_terminal_id: &str,
    ) -> Vec<crate::api::schema::AgentInfo> {
        self.named_terminal_targets(name)
            .filter(|target| target.terminal_id != except_terminal_id)
            .filter_map(|target| self.agent_info(target.ws_idx, target.pane_id))
            .collect()
    }
}

fn available_shell_name(runtime: &crate::terminal::TerminalRuntime) -> Option<String> {
    #[cfg(test)]
    if runtime.child_pid().is_none() {
        return Some("sh".into());
    }
    crate::platform::available_pane_shell(runtime.child_pid()?)
}

pub(super) fn runtime_hosts_agent(
    runtime: &crate::terminal::TerminalRuntime,
    expected: crate::detect::Agent,
) -> bool {
    #[cfg(test)]
    if runtime.child_pid().is_none() {
        return true;
    }
    live_runtime_agent(runtime) == Some(expected)
}

fn live_runtime_agent(runtime: &crate::terminal::TerminalRuntime) -> Option<crate::detect::Agent> {
    let job = crate::detect::foreground_job(runtime.child_pid()?)?;
    crate::detect::identify_agent_in_job(&job)
        .map(|(agent, _)| agent)
        .or_else(|| {
            job.processes
                .iter()
                .find_map(|process| crate::platform::process_agent_hint(process.pid))
        })
}

fn pane_root_is_shell(child_pid: u32) -> bool {
    let Some(job) = crate::platform::foreground_group_leader_job(child_pid) else {
        return false;
    };
    let Some(process) = job.processes.first() else {
        return false;
    };
    let name = process.argv0.as_deref().unwrap_or(&process.name);
    crate::platform::is_pane_shell_process_name(name)
}

fn wait_for_shell_prompt_for_restart(shell_pid: u32) -> Result<String, AgentRestartError> {
    if let Some(shell_name) = crate::platform::available_pane_shell(shell_pid) {
        return Ok(shell_name);
    }
    let Some(job) = crate::detect::foreground_job(shell_pid) else {
        return Err(AgentRestartError::TerminateFailed(
            "could not identify the running agent process".into(),
        ));
    };
    let mut pids: Vec<u32> = job
        .processes
        .iter()
        .map(|process| process.pid)
        .filter(|pid| *pid != shell_pid)
        .collect();
    if pids.is_empty() && job.process_group_id != shell_pid {
        pids.push(job.process_group_id);
    }
    if pids.is_empty() || pids.contains(&shell_pid) {
        return Err(AgentRestartError::TerminateFailed(
            "could not identify the running agent process".into(),
        ));
    }
    crate::platform::signal_processes(&pids, crate::platform::Signal::Terminate);
    if wait_for_shell_prompt(shell_pid, AGENT_RESTART_STOP_GRACE) {
        if let Some(shell_name) = crate::platform::available_pane_shell(shell_pid) {
            return Ok(shell_name);
        }
    }
    crate::platform::signal_processes(&pids, crate::platform::Signal::Kill);
    if wait_for_shell_prompt(shell_pid, AGENT_RESTART_KILL_GRACE) {
        if let Some(shell_name) = crate::platform::available_pane_shell(shell_pid) {
            return Ok(shell_name);
        }
    }
    Err(AgentRestartError::TerminateFailed(
        "agent process did not exit for restart".into(),
    ))
}

fn wait_for_shell_prompt(shell_pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if crate::platform::available_pane_shell(shell_pid).is_some() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub(super) enum AgentRestartError {
    InvalidArgument,
    InvalidTimeout,
    TargetNotFound(String),
    TargetUnavailable(String),
    NotAgent,
    LaunchPending,
    TerminateFailed(String),
    InputFailed(String),
}

pub(super) enum AgentStartError {
    InvalidName,
    UnsupportedKind(String),
    InvalidArgument,
    InvalidTimeout,
    TargetNotFound(String),
    TargetBusy(String),
    TargetUnavailable(String),
    CwdMissing {
        pane: String,
        cwd: String,
    },
    InputFailed(String),
    DuplicateName {
        name: String,
        candidates: Vec<crate::api::schema::AgentInfo>,
    },
}

pub(super) enum AgentRenameError {
    Target(TerminalTargetError),
    InvalidName,
    NotAgent,
    PendingLaunch,
    DuplicateName {
        name: String,
        candidates: Vec<crate::api::schema::AgentInfo>,
    },
}

#[cfg(test)]
mod tests {
    use super::valid_agent_name;

    #[test]
    fn agent_names_use_a_small_cli_safe_grammar() {
        for name in ["a", "reviewer-one", "reviewer_2", &"a".repeat(32)] {
            assert!(valid_agent_name(name), "expected {name:?} to be valid");
        }
        for name in [
            "",
            " reviewer",
            "reviewer ",
            "reviewer one",
            "Reviewer",
            "1reviewer",
            "reviewer.one",
            &"a".repeat(33),
        ] {
            assert!(!valid_agent_name(name), "expected {name:?} to be invalid");
        }
    }
}

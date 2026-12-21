use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use regex::Regex;

use crate::api::schema::{
    AgentNewParams, ErrorBody, ErrorResponse, EventData, EventEnvelope, EventKind, EventMatch,
    EventsWaitParams, Method, Request, ResponseResult, Subscription, SubscriptionEventData,
    SubscriptionEventEnvelope, SuccessResponse,
};
use crate::api::server::{
    dispatch_to_app_with_caller_timeout, dispatch_to_app_with_timeout, should_stop_connection,
    APP_RESPONSE_TIMEOUT, CONNECTION_POLL_INTERVAL,
};
use crate::api::subscriptions::ActiveSubscription;
use crate::api::subscriptions::{match_output, output_match_read_source};
use crate::api::{ApiRequestSender, EventHub};
use crate::ipc::LocalStream;

const AGENT_PROMPT_EFFECT_TIMEOUT_MS: u64 = 5_000;
const AGENT_NEW_DEFAULT_TIMEOUT_MS: u64 = 5_000;
const AGENT_NEW_SETTLEMENT_OBSERVATION_MS: u64 = 1_000;
const AGENT_NEW_PROBE_INTERVAL_MS: u64 = 250;

pub(super) fn wait_for_output(
    request_id: String,
    params: crate::api::schema::PaneWaitForOutputParams,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    crate::logging::api_wait_started(&request_id, &params.pane_id, params.timeout_ms);
    let deadline = params
        .timeout_ms
        .map(|ms| std::time::Instant::now() + std::time::Duration::from_millis(ms));

    let regex = match &params.r#match {
        crate::api::schema::OutputMatch::Regex { value } => match Regex::new(value) {
            Ok(regex) => Some(regex),
            Err(err) => {
                return Ok(Some(
                    serde_json::to_string(&ErrorResponse {
                        id: request_id,
                        error: ErrorBody {
                            code: "invalid_regex".into(),
                            message: err.to_string(),
                        },
                    })
                    .unwrap(),
                ));
            }
        },
        crate::api::schema::OutputMatch::Substring { .. } => None,
    };

    loop {
        if should_stop_connection(stream, running)? {
            crate::logging::api_wait_completed(&request_id, &params.pane_id, "client_disconnected");
            return Ok(None);
        }

        let read_request = Request {
            id: format!("{request_id}:read"),
            method: Method::PaneRead(crate::api::schema::PaneReadParams {
                pane_id: params.pane_id.clone(),
                source: output_match_read_source(&params.source),
                lines: params.lines,
                format: crate::api::schema::ReadFormat::Text,
                strip_ansi: params.strip_ansi,
                intent: crate::api::schema::ReadIntent::Passive,
            }),
        };
        let response =
            dispatch_to_app_with_timeout(read_request, api_tx, Some(APP_RESPONSE_TIMEOUT));
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&response) else {
            return Ok(Some(response));
        };
        if value.get("error").is_some() {
            let mut value = value;
            value["id"] = serde_json::Value::String(request_id.clone());
            return Ok(Some(serde_json::to_string(&value).unwrap()));
        }

        let read_value = value["result"]["read"].clone();
        let Ok(read) = serde_json::from_value::<crate::api::schema::PaneReadResult>(read_value)
        else {
            return Ok(Some(
                serde_json::to_string(&ErrorResponse {
                    id: request_id,
                    error: ErrorBody {
                        code: "internal_error".into(),
                        message: "failed to decode pane read result".into(),
                    },
                })
                .unwrap(),
            ));
        };

        let matched_line = match_output(&read.text, &params.r#match, regex.as_ref());
        if matched_line.is_some() {
            let revision = read.revision;
            crate::logging::api_wait_completed(&request_id, &params.pane_id, "matched");
            return Ok(Some(
                serde_json::to_string(&SuccessResponse {
                    id: request_id,
                    result: ResponseResult::OutputMatched {
                        pane_id: read.pane_id.clone(),
                        revision,
                        matched_line,
                        read,
                    },
                })
                .unwrap(),
            ));
        }

        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            crate::logging::api_wait_timed_out(&request_id, &params.pane_id);
            return Ok(Some(
                serde_json::to_string(&ErrorResponse {
                    id: request_id,
                    error: ErrorBody {
                        code: "timeout".into(),
                        message: "timed out waiting for output match".into(),
                    },
                })
                .unwrap(),
            ));
        }

        std::thread::sleep(CONNECTION_POLL_INTERVAL);
    }
}

const CHILD_PROBE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

pub(super) fn wait_for_agent(
    request_id: String,
    params: crate::api::schema::AgentWaitParams,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    let started = std::time::Instant::now();
    let deadline = params
        .timeout_ms
        .and_then(|ms| started.checked_add(std::time::Duration::from_millis(ms)));
    let last_event_sequence = event_hub.current_sequence();
    let initial = match agent_get_children(
        &request_id,
        &params.target,
        api_tx,
        None,
        params.wait_children,
    ) {
        Ok(agent) => agent,
        Err(response) => {
            return serde_json::to_string(&response)
                .map(Some)
                .map_err(std::io::Error::other);
        }
    };
    let until = agent_wait_statuses(params.until);
    if agent_wait_matches_with_children(&initial, &until, None, params.wait_children) {
        return agent_wait_success(request_id, initial).map(Some);
    }
    if initial.agent_status == crate::api::schema::AgentStatus::Exited
        && !until.contains(&crate::api::schema::AgentStatus::Exited)
    {
        return agent_wait_not_running(request_id).map(Some);
    }

    match wait_for_resolved_agent(
        request_id.clone(),
        ResolvedAgentWait {
            target: params.target,
            until,
            deadline,
            wait_children: params.wait_children,
            initial,
            last_event_sequence,
            after_state_change_seq: None,
            accept_transient_status: true,
            timeout_kind: AgentWaitTimeoutKind::Status,
        },
        stream,
        api_tx,
        event_hub,
        running,
    )? {
        Some(AgentWaitOutcome::Matched(agent)) => agent_wait_success(request_id, *agent).map(Some),
        Some(AgentWaitOutcome::Response(response)) => Ok(Some(response)),
        None => Ok(None),
    }
}
pub(super) fn agent_new(
    request_id: String,
    mut params: AgentNewParams,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    if !params.timeout_is_valid() {
        return agent_new_error(
            &request_id,
            "invalid_agent_timeout",
            AgentNewParams::INVALID_TIMEOUT_MESSAGE,
        )
        .map(Some);
    }
    let target = params.target.clone();
    let started = std::time::Instant::now();
    let timeout_ms = params.timeout_ms.unwrap_or(AGENT_NEW_DEFAULT_TIMEOUT_MS);
    let Some(deadline) = started.checked_add(std::time::Duration::from_millis(timeout_ms)) else {
        return agent_new_error(
            &request_id,
            "invalid_agent_timeout",
            AgentNewParams::INVALID_TIMEOUT_MESSAGE,
        )
        .map(Some);
    };
    let deadline = Some(deadline);
    let last_event_sequence = event_hub.current_sequence();
    let before = match agent_get(&request_id, &params.target, api_tx, deadline) {
        Ok(agent) => agent,
        Err(error) => {
            return serde_json::to_string(&error)
                .map(Some)
                .map_err(std::io::Error::other)
        }
    };
    params.dispatch_context = Some(crate::api::schema::AgentNewDispatchContext {
        expected_terminal_id: before.terminal_id.clone(),
        expected_pane_id: before.pane_id.clone(),
        deadline,
    });
    let response = dispatch_agent_new_with_deadline(
        Request {
            id: request_id.clone(),
            method: Method::AgentNew(params),
        },
        api_tx,
        deadline,
    );
    let submitted = match agent_from_response(&request_id, &response) {
        Ok(agent) => agent,
        Err(error) if matches!(error.error.code.as_str(), "timeout" | "server_unavailable") => {
            match agent_get_with_grace(&request_id, &target, api_tx, false) {
                Ok(current)
                    if agent_wait_identity_matches(
                        &current,
                        &before.terminal_id,
                        &before.pane_id,
                        before.matches_name(&target).then_some(target.as_str()),
                        before.agent.as_deref(),
                    ) =>
                {
                    let diagnostic =
                        serde_json::to_string(&current).map_err(std::io::Error::other)?;
                    return agent_new_error(
                        &request_id,
                        "timeout",
                        &format!("agent.new acknowledgement was not received; pinned diagnostic state is not confirmation: {diagnostic}"),
                    )
                    .map(Some);
                }
                Ok(_) => return agent_wait_not_running(request_id).map(Some),
                Err(diagnostic) => {
                    return agent_new_error(
                        &request_id,
                        "timeout",
                        &format!("agent.new acknowledgement was not received; pinned diagnostic unavailable ({})", diagnostic.error.code),
                    )
                    .map(Some);
                }
            }
        }
        Err(error) => {
            return serde_json::to_string(&error)
                .map(Some)
                .map_err(std::io::Error::other);
        }
    };
    if !agent_wait_identity_matches(
        &submitted,
        &before.terminal_id,
        &before.pane_id,
        before.matches_name(&target).then_some(target.as_str()),
        before.agent.as_deref(),
    ) {
        return agent_wait_not_running(request_id).map(Some);
    }
    wait_for_agent_new(
        request_id,
        target.to_owned(),
        deadline,
        submitted,
        last_event_sequence,
        stream,
        api_tx,
        event_hub,
        running,
    )
}

fn agent_new_error(request_id: &str, code: &str, message: &str) -> std::io::Result<String> {
    serde_json::to_string(&ErrorResponse {
        id: request_id.into(),
        error: ErrorBody {
            code: code.into(),
            message: message.into(),
        },
    })
    .map_err(std::io::Error::other)
}

fn agent_new_settled_outcome(
    request_id: &str,
    current: crate::api::schema::AgentInfo,
) -> std::io::Result<String> {
    let final_state = serde_json::to_string(&current).map_err(std::io::Error::other)?;
    agent_new_error(
        request_id,
        "agent_new_unconfirmed",
        &format!("the new conversation did not reach a confirmed settled state; final identity-checked pane state: {final_state}; input may already have been submitted"),
    )
}

fn agent_new_timeout_response(
    request_id: &str,
    current: &crate::api::schema::AgentInfo,
) -> std::io::Result<String> {
    let code = if matches!(
        current.agent_status,
        crate::api::schema::AgentStatus::Idle | crate::api::schema::AgentStatus::Done
    ) {
        "agent_new_unconfirmed"
    } else {
        "timeout"
    };
    let final_state = serde_json::to_string(current).map_err(std::io::Error::other)?;
    agent_new_error(
        request_id,
        code,
        &format!("the new conversation did not reach a confirmed settled state; final identity-checked pane state: {final_state}; input may already have been submitted"),
    )
}

fn agent_session_changed(before: Option<&str>, after: &crate::api::schema::AgentInfo) -> bool {
    before
        .zip(after.session_id())
        .is_some_and(|(before, after)| before != after)
}

fn agent_new_session_confirmed(
    before_session_id: Option<&str>,
    current: &crate::api::schema::AgentInfo,
) -> bool {
    matches!(
        current.agent_status,
        crate::api::schema::AgentStatus::Idle | crate::api::schema::AgentStatus::Done
    ) && agent_session_changed(before_session_id, current)
}

fn agent_new_before_session_id(kind: &AgentWaitTimeoutKind) -> Option<&str> {
    match kind {
        AgentWaitTimeoutKind::AgentNew {
            before_session_id, ..
        } => before_session_id.as_deref(),
        _ => None,
    }
}

fn wait_for_agent_new(
    request_id: String,
    target: String,
    deadline: Option<std::time::Instant>,
    current: crate::api::schema::AgentInfo,
    last_event_sequence: u64,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    let initially_working = current.agent_status == crate::api::schema::AgentStatus::Working;

    let Some(outcome) = wait_for_resolved_agent(
        request_id.clone(),
        ResolvedAgentWait {
            target,
            until: Vec::new(),
            deadline,
            wait_children: false,
            initial: current.clone(),
            last_event_sequence,
            after_state_change_seq: None,
            accept_transient_status: false,
            timeout_kind: AgentWaitTimeoutKind::AgentNew {
                before_session_id: current.session_id().map(str::to_owned),
                initially_working,
            },
        },
        stream,
        api_tx,
        event_hub,
        running,
    )?
    else {
        return Ok(None);
    };
    match outcome {
        AgentWaitOutcome::Matched(agent) => agent_wait_success(request_id, *agent).map(Some),
        AgentWaitOutcome::Response(response) => Ok(Some(response)),
    }
}

pub(super) fn prompt_agent(
    request_id: String,
    mut params: crate::api::schema::AgentPromptParams,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    let Some(wait) = params.wait.clone() else {
        return Ok(Some(dispatch_to_app_with_timeout(
            Request {
                id: request_id,
                method: Method::AgentPrompt(params),
            },
            api_tx,
            None,
        )));
    };
    let wait_started = std::time::Instant::now();
    let deadline = wait
        .timeout_ms
        .and_then(|ms| wait_started.checked_add(std::time::Duration::from_millis(ms)));
    let before_prompt = match agent_get(&request_id, &params.target, api_tx, deadline) {
        Ok(agent) => agent,
        Err(response) => {
            return serde_json::to_string(&response)
                .map(Some)
                .map_err(std::io::Error::other);
        }
    };
    let prompt_started_working =
        before_prompt.agent_status == crate::api::schema::AgentStatus::Working;
    let target = params.target.clone();
    if let Some(prompt_wait) = params.wait.as_mut() {
        prompt_wait.submission_deadline = deadline;
    }
    let last_event_sequence = event_hub.current_sequence();
    let prompt_request = Request {
        id: request_id.clone(),
        method: Method::AgentPrompt(params),
    };
    let prompt_response = dispatch_to_app_with_caller_timeout(
        prompt_request,
        api_tx,
        deadline.map(|deadline| deadline.saturating_duration_since(std::time::Instant::now())),
    );
    let Ok(prompted) = agent_from_response(&request_id, &prompt_response) else {
        return Ok(Some(prompt_response));
    };
    if !agent_wait_identity_matches(
        &prompted,
        &before_prompt.terminal_id,
        &before_prompt.pane_id,
        before_prompt
            .matches_name(&target)
            .then_some(target.as_str()),
        before_prompt.agent.as_deref(),
    ) {
        return agent_wait_not_running(request_id).map(Some);
    }
    let prompt_activity_observed = prompt_started_working
        || matches!(
            prompted.agent_status,
            crate::api::schema::AgentStatus::Working | crate::api::schema::AgentStatus::Blocked
        );
    let prompt_state_change_seq = prompted.state_change_seq;
    let until = agent_wait_statuses(wait.until);
    let mut initial = prompted;
    if !prompt_activity_observed {
        let remaining_timeout_ms = remaining_timeout_ms(wait.timeout_ms, wait_started);
        let (effect_timeout_ms, timeout_kind) = match remaining_timeout_ms {
            Some(timeout_ms) if timeout_ms <= AGENT_PROMPT_EFFECT_TIMEOUT_MS => {
                (timeout_ms, AgentWaitTimeoutKind::Status)
            }
            _ => (
                AGENT_PROMPT_EFFECT_TIMEOUT_MS,
                AgentWaitTimeoutKind::PromptStalled {
                    timeout_ms: AGENT_PROMPT_EFFECT_TIMEOUT_MS,
                },
            ),
        };
        let effect_cutoff = std::time::Instant::now()
            .checked_add(std::time::Duration::from_millis(effect_timeout_ms));
        let activity_deadline = match (deadline, effect_cutoff) {
            (Some(caller), Some(effect)) => Some(caller.min(effect)),
            (Some(caller), None) | (None, Some(caller)) => Some(caller),
            (None, None) => None,
        };
        let Some(outcome) = wait_for_resolved_agent(
            request_id.clone(),
            ResolvedAgentWait {
                target: target.clone(),
                until: prompt_activity_statuses(),
                deadline: activity_deadline,
                wait_children: false,
                initial,
                last_event_sequence,
                after_state_change_seq: Some(prompt_state_change_seq),
                accept_transient_status: true,
                timeout_kind,
            },
            stream,
            api_tx,
            event_hub,
            running,
        )?
        else {
            return Ok(None);
        };
        initial = match outcome {
            AgentWaitOutcome::Matched(agent) => *agent,
            AgentWaitOutcome::Response(response) => return Ok(Some(response)),
        };
    }
    if agent_wait_matches(&initial, &until, None) {
        return agent_prompt_success(request_id, initial).map(Some);
    }
    let Some(outcome) = wait_for_resolved_agent(
        request_id.clone(),
        ResolvedAgentWait {
            target,
            until,
            deadline,
            wait_children: false,
            initial,
            last_event_sequence,
            after_state_change_seq: None,
            accept_transient_status: false,
            timeout_kind: AgentWaitTimeoutKind::Status,
        },
        stream,
        api_tx,
        event_hub,
        running,
    )?
    else {
        return Ok(None);
    };
    let agent = match outcome {
        AgentWaitOutcome::Matched(agent) => *agent,
        AgentWaitOutcome::Response(response) => return Ok(Some(response)),
    };
    agent_prompt_success(request_id, agent).map(Some)
}

fn remaining_timeout_ms(total_ms: Option<u64>, started: std::time::Instant) -> Option<u64> {
    total_ms.map(|total_ms| {
        let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        total_ms.saturating_sub(elapsed_ms)
    })
}

fn agent_prompt_success(
    request_id: String,
    agent: crate::api::schema::AgentInfo,
) -> std::io::Result<String> {
    serde_json::to_string(&SuccessResponse {
        id: request_id,
        result: ResponseResult::AgentPrompted { agent },
    })
    .map_err(std::io::Error::other)
}

struct ResolvedAgentWait {
    target: String,
    until: Vec<crate::api::schema::AgentStatus>,
    deadline: Option<std::time::Instant>,
    wait_children: bool,
    initial: crate::api::schema::AgentInfo,
    last_event_sequence: u64,
    after_state_change_seq: Option<u64>,
    accept_transient_status: bool,
    timeout_kind: AgentWaitTimeoutKind,
}

#[derive(Clone)]
enum AgentWaitTimeoutKind {
    Status,
    PromptStalled {
        timeout_ms: u64,
    },
    AgentNew {
        before_session_id: Option<String>,
        initially_working: bool,
    },
}

enum AgentWaitOutcome {
    Matched(Box<crate::api::schema::AgentInfo>),
    Response(String),
}

fn wait_for_resolved_agent(
    request_id: String,
    wait: ResolvedAgentWait,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<AgentWaitOutcome>> {
    enum ProbeOutcome {
        Continue(crate::api::schema::AgentInfo),
        Matched(crate::api::schema::AgentInfo),
        Response(String),
    }

    fn evaluate(
        request_id: &str,
        wait: &ResolvedAgentWait,
        agent: crate::api::schema::AgentInfo,
        observed_working: &mut bool,
        matched_event_status: Option<crate::api::schema::AgentStatus>,
        unconfirmed_ready: bool,
    ) -> std::io::Result<ProbeOutcome> {
        let expected = &wait.initial;
        if !agent_wait_identity_matches(
            &agent,
            &expected.terminal_id,
            &expected.pane_id,
            expected
                .matches_name(&wait.target)
                .then_some(wait.target.as_str()),
            expected.agent.as_deref(),
        ) {
            return Ok(ProbeOutcome::Response(agent_wait_not_running(
                request_id.to_owned(),
            )?));
        }
        if let AgentWaitTimeoutKind::AgentNew {
            before_session_id, ..
        } = &wait.timeout_kind
        {
            match agent.agent_status {
                crate::api::schema::AgentStatus::Working => *observed_working = true,
                crate::api::schema::AgentStatus::Blocked => {
                    return Ok(ProbeOutcome::Response(agent_new_error(
                        request_id,
                        "agent_blocked",
                        "agent became blocked while starting a new conversation",
                    )?));
                }
                crate::api::schema::AgentStatus::Unknown => {
                    return Ok(ProbeOutcome::Response(agent_new_error(
                        request_id,
                        "agent_not_ready",
                        "agent state became unknown while starting a new conversation",
                    )?));
                }
                crate::api::schema::AgentStatus::Idle | crate::api::schema::AgentStatus::Done => {
                    if agent_new_session_confirmed(before_session_id.as_deref(), &agent) {
                        return Ok(ProbeOutcome::Matched(agent));
                    }
                    if unconfirmed_ready {
                        return Ok(ProbeOutcome::Response(agent_new_settled_outcome(
                            request_id, agent,
                        )?));
                    }
                }
                crate::api::schema::AgentStatus::Exited => {
                    return Ok(ProbeOutcome::Response(agent_wait_not_running(
                        request_id.to_owned(),
                    )?));
                }
            }
            return Ok(ProbeOutcome::Continue(agent));
        }
        if agent.agent_status == crate::api::schema::AgentStatus::Exited
            && !wait
                .until
                .contains(&crate::api::schema::AgentStatus::Exited)
        {
            return Ok(ProbeOutcome::Response(agent_wait_not_running(
                request_id.to_owned(),
            )?));
        }
        if let Some(status) = matched_event_status {
            let mut matched = agent.clone();
            matched.agent_status = status;
            if agent_wait_children_settled(&matched, wait.wait_children) {
                return Ok(ProbeOutcome::Matched(matched));
            }
        }
        if agent_wait_matches_with_children(
            &agent,
            &wait.until,
            wait.after_state_change_seq,
            wait.wait_children,
        ) {
            return Ok(ProbeOutcome::Matched(agent));
        }
        Ok(ProbeOutcome::Continue(agent))
    }

    let deadline = wait.deadline;
    let pane_id = wait.initial.pane_id.clone();
    let mut current = wait.initial.clone();
    let mut last_event_sequence = wait.last_event_sequence;
    let is_agent_new = matches!(&wait.timeout_kind, AgentWaitTimeoutKind::AgentNew { .. });
    let mut observed_working = matches!(
        &wait.timeout_kind,
        AgentWaitTimeoutKind::AgentNew {
            initially_working: true,
            ..
        }
    );
    let mut should_probe = is_agent_new;
    let mut next_agent_new_probe = std::time::Instant::now();
    let mut settlement_deadline = None;
    let mut last_child_probe = std::time::Instant::now();

    loop {
        if should_stop_connection(stream, running)? {
            return Ok(None);
        }

        let mut matched_event_status = None;
        for (sequence, event) in event_hub.events_after(last_event_sequence) {
            last_event_sequence = sequence;
            match event.data {
                EventData::PaneAgentDetected {
                    pane_id: event_pane,
                    agent,
                    released,
                    final_status,
                    ..
                } if event_pane == pane_id => {
                    if released {
                        if !is_agent_new {
                            if let Some(status) = final_status
                                .filter(|status| wait.until.contains(status))
                                .or(matched_event_status)
                            {
                                let mut matched = wait.initial.clone();
                                matched.agent_status = status;
                                if agent_wait_children_settled(&matched, wait.wait_children) {
                                    return Ok(Some(AgentWaitOutcome::Matched(Box::new(matched))));
                                }
                                if wait.wait_children
                                    && matches!(
                                        status,
                                        crate::api::schema::AgentStatus::Idle
                                            | crate::api::schema::AgentStatus::Done
                                    )
                                {
                                    matched_event_status = Some(status);
                                    should_probe = true;
                                    continue;
                                }
                            }
                        }
                        return agent_wait_not_running(request_id)
                            .map(AgentWaitOutcome::Response)
                            .map(Some);
                    }
                    if !is_agent_new
                        && agent.is_some()
                        && wait.initial.agent.is_some()
                        && agent != wait.initial.agent
                    {
                        return agent_wait_not_running(request_id)
                            .map(AgentWaitOutcome::Response)
                            .map(Some);
                    }
                    should_probe = true;
                }
                EventData::PaneAgentStatusChanged {
                    pane_id: event_pane,
                    agent_status,
                    ..
                } if event_pane == pane_id => {
                    if is_agent_new && agent_status == crate::api::schema::AgentStatus::Working {
                        observed_working = true;
                    }
                    if wait.accept_transient_status && wait.until.contains(&agent_status) {
                        matched_event_status = Some(agent_status);
                    }
                    should_probe = true;
                }
                EventData::PaneUpdated { pane } if pane.pane_id == pane_id => {
                    should_probe = true;
                }
                EventData::PaneMoved {
                    previous_pane_id, ..
                } if previous_pane_id == pane_id => {
                    return agent_wait_not_running(request_id)
                        .map(AgentWaitOutcome::Response)
                        .map(Some);
                }
                EventData::PaneClosed {
                    pane_id: event_pane,
                    ..
                }
                | EventData::PaneExited {
                    pane_id: event_pane,
                    ..
                } if event_pane == pane_id => {
                    return agent_wait_not_running(request_id)
                        .map(AgentWaitOutcome::Response)
                        .map(Some);
                }
                _ => {}
            }
        }

        let now = std::time::Instant::now();
        // A child process exiting raises no pane event, so poll for it.
        if wait.wait_children && last_child_probe.elapsed() >= CHILD_PROBE_INTERVAL {
            should_probe = true;
        }
        if is_agent_new
            && (now >= next_agent_new_probe
                || settlement_deadline.is_some_and(|cutoff| now >= cutoff))
        {
            should_probe = true;
        }
        if should_probe {
            last_child_probe = std::time::Instant::now();
            match agent_get_children(
                &request_id,
                &wait.target,
                api_tx,
                deadline,
                wait.wait_children,
            ) {
                Ok(agent) => {
                    let now = std::time::Instant::now();
                    if is_agent_new
                        && observed_working
                        && matches!(
                            agent.agent_status,
                            crate::api::schema::AgentStatus::Idle
                                | crate::api::schema::AgentStatus::Done
                        )
                        && agent_new_before_session_id(&wait.timeout_kind)
                            .zip(agent.session_id())
                            .is_none_or(|(before, after)| before == after)
                        && settlement_deadline.is_none()
                    {
                        if let Some(observation_end) = now.checked_add(
                            std::time::Duration::from_millis(AGENT_NEW_SETTLEMENT_OBSERVATION_MS),
                        ) {
                            settlement_deadline = Some(
                                deadline
                                    .map_or(observation_end, |cutoff| cutoff.min(observation_end)),
                            );
                        }
                    }
                    let unconfirmed_ready =
                        is_agent_new && settlement_deadline.is_some_and(|cutoff| now >= cutoff);
                    match evaluate(
                        &request_id,
                        &wait,
                        agent,
                        &mut observed_working,
                        matched_event_status,
                        unconfirmed_ready,
                    )? {
                        ProbeOutcome::Matched(agent) => {
                            return Ok(Some(AgentWaitOutcome::Matched(Box::new(agent))));
                        }
                        ProbeOutcome::Response(response) => {
                            return Ok(Some(AgentWaitOutcome::Response(response)));
                        }
                        ProbeOutcome::Continue(agent) => current = agent,
                    }
                }
                Err(error)
                    if error.error.code == "timeout"
                        && deadline.is_some_and(|cutoff| std::time::Instant::now() >= cutoff) => {}
                Err(error) => {
                    return agent_wait_probe_error(error)
                        .map(AgentWaitOutcome::Response)
                        .map(Some);
                }
            }
            should_probe = false;
            if is_agent_new {
                next_agent_new_probe = std::time::Instant::now()
                    + std::time::Duration::from_millis(AGENT_NEW_PROBE_INTERVAL_MS);
            }
        }

        if deadline.is_some_and(|cutoff| std::time::Instant::now() >= cutoff) {
            match agent_get_with_grace(&request_id, &wait.target, api_tx, wait.wait_children) {
                Ok(final_agent) => {
                    match evaluate(
                        &request_id,
                        &wait,
                        final_agent,
                        &mut observed_working,
                        matched_event_status,
                        true,
                    )? {
                        ProbeOutcome::Matched(agent) => {
                            return Ok(Some(AgentWaitOutcome::Matched(Box::new(agent))));
                        }
                        ProbeOutcome::Response(response) => {
                            return Ok(Some(AgentWaitOutcome::Response(response)));
                        }
                        ProbeOutcome::Continue(final_agent) => {
                            return agent_wait_timeout(
                                request_id,
                                wait.timeout_kind,
                                &final_agent,
                                true,
                                None,
                            )
                            .map(AgentWaitOutcome::Response)
                            .map(Some);
                        }
                    }
                }
                Err(error) if error.error.code == "agent_not_found" => {
                    return agent_wait_probe_error(error)
                        .map(AgentWaitOutcome::Response)
                        .map(Some);
                }
                Err(error) if is_agent_new => {
                    return agent_new_final_read_unavailable(
                        &request_id,
                        &current,
                        &error.error.code,
                    )
                    .map(AgentWaitOutcome::Response)
                    .map(Some);
                }
                Err(error) => {
                    return agent_wait_timeout(
                        request_id,
                        wait.timeout_kind,
                        &current,
                        false,
                        Some(&error.error.code),
                    )
                    .map(AgentWaitOutcome::Response)
                    .map(Some);
                }
            }
        }

        std::thread::sleep(CONNECTION_POLL_INTERVAL);
    }
}

fn prompt_activity_statuses() -> Vec<crate::api::schema::AgentStatus> {
    vec![
        crate::api::schema::AgentStatus::Working,
        crate::api::schema::AgentStatus::Blocked,
    ]
}

fn agent_wait_statuses(
    until: Vec<crate::api::schema::AgentStatus>,
) -> Vec<crate::api::schema::AgentStatus> {
    if until.is_empty() {
        vec![
            crate::api::schema::AgentStatus::Idle,
            crate::api::schema::AgentStatus::Done,
            crate::api::schema::AgentStatus::Blocked,
        ]
    } else {
        until
    }
}

fn agent_wait_identity_matches(
    agent: &crate::api::schema::AgentInfo,
    expected_terminal_id: &str,
    expected_pane_id: &str,
    expected_name: Option<&str>,
    expected_agent: Option<&str>,
) -> bool {
    agent.terminal_id == expected_terminal_id
        && agent.pane_id == expected_pane_id
        && expected_name.is_none_or(|name| agent.matches_name(name))
        && match (expected_agent, agent.agent.as_deref()) {
            (Some(expected), Some(current)) => expected == current,
            (Some(_), None) => agent.name.is_some(),
            (None, _) => true,
        }
}

fn agent_wait_matches(
    agent: &crate::api::schema::AgentInfo,
    until: &[crate::api::schema::AgentStatus],
    after_state_change_seq: Option<u64>,
) -> bool {
    until.contains(&agent.agent_status)
        && after_state_change_seq.is_none_or(|baseline| agent.state_change_seq > baseline)
}

fn agent_wait_matches_with_children(
    agent: &crate::api::schema::AgentInfo,
    until: &[crate::api::schema::AgentStatus],
    after_state_change_seq: Option<u64>,
    wait_children: bool,
) -> bool {
    agent_wait_matches(agent, until, after_state_change_seq)
        && agent_wait_children_settled(agent, wait_children)
}

fn agent_wait_children_settled(agent: &crate::api::schema::AgentInfo, wait_children: bool) -> bool {
    !wait_children
        || !matches!(
            agent.agent_status,
            crate::api::schema::AgentStatus::Idle | crate::api::schema::AgentStatus::Done
        )
        || agent.busy_children.unwrap_or(0) == 0
}

fn agent_get(
    request_id: &str,
    target: &str,
    api_tx: &ApiRequestSender,
    deadline: Option<std::time::Instant>,
) -> Result<crate::api::schema::AgentInfo, ErrorResponse> {
    agent_get_children(request_id, target, api_tx, deadline, false)
}

fn agent_get_children(
    request_id: &str,
    target: &str,
    api_tx: &ApiRequestSender,
    deadline: Option<std::time::Instant>,
    with_children: bool,
) -> Result<crate::api::schema::AgentInfo, ErrorResponse> {
    let request = Request {
        id: format!("{request_id}:agent"),
        method: Method::AgentGet(crate::api::schema::AgentTarget {
            target: target.to_string(),
            // Child counts are only filled in for a full lookup.
            metadata_only: !with_children,
        }),
    };
    agent_from_response(request_id, &dispatch_agent_probe(request, api_tx, deadline))
}

fn dispatch_agent_probe(
    request: Request,
    api_tx: &ApiRequestSender,
    deadline: Option<std::time::Instant>,
) -> String {
    let timeout = deadline
        .map(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
        .unwrap_or(APP_RESPONSE_TIMEOUT)
        .min(APP_RESPONSE_TIMEOUT);
    if timeout.is_zero() {
        return serde_json::to_string(&ErrorResponse {
            id: request.id,
            error: ErrorBody {
                code: "timeout".into(),
                message: "caller deadline expired before agent probe".into(),
            },
        })
        .unwrap_or_default();
    }
    dispatch_to_app_with_caller_timeout(request, api_tx, Some(timeout))
}

fn dispatch_agent_new_with_deadline(
    request: Request,
    api_tx: &ApiRequestSender,
    deadline: Option<std::time::Instant>,
) -> String {
    match deadline {
        Some(deadline) => {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return serde_json::to_string(&ErrorResponse {
                    id: request.id,
                    error: ErrorBody {
                        code: "agent_new_not_submitted".into(),
                        message: "agent.new expired before dispatch; input was not sent".into(),
                    },
                })
                .unwrap_or_default();
            }
            dispatch_to_app_with_caller_timeout(request, api_tx, Some(remaining))
        }
        None => dispatch_to_app_with_timeout(request, api_tx, None),
    }
}

fn agent_get_with_grace(
    request_id: &str,
    target: &str,
    api_tx: &ApiRequestSender,
    with_children: bool,
) -> Result<crate::api::schema::AgentInfo, ErrorResponse> {
    let Some(deadline) =
        std::time::Instant::now().checked_add(std::time::Duration::from_millis(250))
    else {
        return Err(ErrorResponse {
            id: request_id.into(),
            error: ErrorBody {
                code: "timeout".into(),
                message: "bounded agent.get deadline overflowed".into(),
            },
        });
    };
    agent_get_children(request_id, target, api_tx, Some(deadline), with_children)
}

fn agent_new_final_read_unavailable(
    request_id: &str,
    current: &crate::api::schema::AgentInfo,
    error_code: &str,
) -> std::io::Result<String> {
    let state = serde_json::to_string(current).map_err(std::io::Error::other)?;
    let unconfirmed = matches!(
        current.agent_status,
        crate::api::schema::AgentStatus::Idle | crate::api::schema::AgentStatus::Done
    );
    agent_new_error(
        request_id,
        if unconfirmed { "agent_new_unconfirmed" } else { "timeout" },
        &format!("final pinned agent.get failed ({error_code}); last identity-checked state may be stale: {state}"),
    )
}

fn agent_from_response(
    request_id: &str,
    response: &str,
) -> Result<crate::api::schema::AgentInfo, ErrorResponse> {
    let value: serde_json::Value = serde_json::from_str(response).map_err(|_| ErrorResponse {
        id: request_id.into(),
        error: ErrorBody {
            code: "internal_error".into(),
            message: "failed to decode agent response".into(),
        },
    })?;
    if value.get("error").is_some() {
        let error = serde_json::from_value(value["error"].clone()).map_err(|_| ErrorResponse {
            id: request_id.into(),
            error: ErrorBody {
                code: "internal_error".into(),
                message: "failed to decode agent error".into(),
            },
        })?;
        return Err(ErrorResponse {
            id: request_id.into(),
            error,
        });
    }
    serde_json::from_value(value["result"]["agent"].clone()).map_err(|_| ErrorResponse {
        id: request_id.into(),
        error: ErrorBody {
            code: "internal_error".into(),
            message: "failed to decode agent result".into(),
        },
    })
}

fn agent_wait_success(
    request_id: String,
    agent: crate::api::schema::AgentInfo,
) -> std::io::Result<String> {
    serde_json::to_string(&SuccessResponse {
        id: request_id,
        result: ResponseResult::AgentInfo { agent },
    })
    .map_err(std::io::Error::other)
}

fn agent_wait_timeout(
    request_id: String,
    kind: AgentWaitTimeoutKind,
    current: &crate::api::schema::AgentInfo,
    final_read_succeeded: bool,
    final_read_error: Option<&str>,
) -> std::io::Result<String> {
    let state = serde_json::to_string(current).map_err(std::io::Error::other)?;
    let detail = match final_read_error {
        Some(code) => format!(
            "final agent.get failed ({code}); last identity-checked state may be stale: {state}"
        ),
        None if final_read_succeeded => format!("final pinned pane state: {state}"),
        None => format!("last identity-checked pane state may be stale: {state}"),
    };
    let (code, message) = match kind {
        AgentWaitTimeoutKind::Status => ("timeout", format!("timed out waiting for agent status; {detail}")),
        AgentWaitTimeoutKind::PromptStalled { timeout_ms } => (
            "agent_prompt_stalled",
            format!("agent prompt produced no observed working or blocked state within {timeout_ms} ms; {detail}"),
        ),
        AgentWaitTimeoutKind::AgentNew { .. } => {
            return agent_new_timeout_response(&request_id, current);
        }
    };
    serde_json::to_string(&ErrorResponse {
        id: request_id,
        error: ErrorBody {
            code: code.into(),
            message,
        },
    })
    .map_err(std::io::Error::other)
}

fn agent_wait_not_running(request_id: String) -> std::io::Result<String> {
    serde_json::to_string(&ErrorResponse {
        id: request_id,
        error: ErrorBody {
            code: "agent_not_running".into(),
            message: "agent is no longer running in the target pane".into(),
        },
    })
    .map_err(std::io::Error::other)
}

fn agent_wait_probe_error(response: ErrorResponse) -> std::io::Result<String> {
    if response.error.code == "agent_not_found" {
        return agent_wait_not_running(response.id);
    }
    serde_json::to_string(&response).map_err(std::io::Error::other)
}

pub(super) fn wait_for_event(
    request_id: String,
    params: EventsWaitParams,
    stream: &mut LocalStream,
    api_tx: &ApiRequestSender,
    event_hub: &EventHub,
    running: &Arc<AtomicBool>,
) -> std::io::Result<Option<String>> {
    let deadline = params
        .timeout_ms
        .map(|ms| std::time::Instant::now() + std::time::Duration::from_millis(ms));

    let subscription = match event_match_subscription(&request_id, params.match_event) {
        Ok(subscription) => subscription,
        Err(response) => return Ok(Some(serde_json::to_string(&response).unwrap())),
    };
    let mut active = match ActiveSubscription::new(
        subscription,
        &request_id,
        0,
        api_tx,
        event_hub,
        event_hub.current_sequence(),
    ) {
        Ok(active) => active,
        Err(response) => return Ok(Some(serde_json::to_string(&response).unwrap())),
    };

    loop {
        if should_stop_connection(stream, running)? {
            return Ok(None);
        }

        match active.poll_for_wait(api_tx, event_hub) {
            Ok(Some(event)) => return Ok(Some(wait_matched_response(&request_id, event))),
            Ok(None) => {}
            Err(mut response) if response.error.code == "pane_not_found" => {
                response.id = request_id;
                return serde_json::to_string(&response)
                    .map(Some)
                    .map_err(std::io::Error::other);
            }
            Err(_) => {}
        }

        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            return Ok(Some(
                serde_json::to_string(&ErrorResponse {
                    id: request_id,
                    error: ErrorBody {
                        code: "timeout".into(),
                        message: "timed out waiting for event match".into(),
                    },
                })
                .unwrap(),
            ));
        }

        std::thread::sleep(CONNECTION_POLL_INTERVAL);
    }
}

fn event_match_subscription(
    request_id: &str,
    match_event: EventMatch,
) -> Result<Subscription, ErrorResponse> {
    match match_event {
        EventMatch::PaneAgentStatusChanged {
            pane_id,
            agent_status,
        } => Ok(Subscription::PaneAgentStatusChanged {
            pane_id,
            agent_status: Some(agent_status),
        }),
        _ => Err(ErrorResponse {
            id: request_id.into(),
            error: ErrorBody {
                code: "unsupported_event_wait_match".into(),
                message: "events.wait currently supports pane agent status matches".into(),
            },
        }),
    }
}

fn wait_matched_response(request_id: &str, event: serde_json::Value) -> String {
    let Ok(event) = serde_json::from_value::<SubscriptionEventEnvelope>(event) else {
        return serde_json::to_string(&ErrorResponse {
            id: request_id.into(),
            error: ErrorBody {
                code: "internal_error".into(),
                message: "failed to decode matched event".into(),
            },
        })
        .unwrap();
    };

    let SubscriptionEventData::PaneAgentStatusChanged(data) = event.data else {
        return serde_json::to_string(&ErrorResponse {
            id: request_id.into(),
            error: ErrorBody {
                code: "unsupported_event_wait_match".into(),
                message: "events.wait currently supports pane agent status matches".into(),
            },
        })
        .unwrap();
    };

    serde_json::to_string(&SuccessResponse {
        id: request_id.into(),
        result: ResponseResult::WaitMatched {
            event: EventEnvelope {
                event: EventKind::PaneAgentStatusChanged,
                data: EventData::PaneAgentStatusChanged {
                    pane_id: data.pane_id,
                    workspace_id: data.workspace_id,
                    agent_status: data.agent_status,
                    blocked_summary: data.blocked_summary,
                    agent: data.agent,
                    title: data.title,
                    display_agent: data.display_agent,
                    state_labels: data.state_labels,
                },
            },
        },
    })
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_wait_probe_only_translates_agent_disappearance() {
        let disappeared = agent_wait_probe_error(ErrorResponse {
            id: "wait".into(),
            error: ErrorBody {
                code: "agent_not_found".into(),
                message: "missing".into(),
            },
        })
        .unwrap();
        let disappeared: ErrorResponse = serde_json::from_str(&disappeared).unwrap();
        assert_eq!(disappeared.id, "wait");
        assert_eq!(disappeared.error.code, "agent_not_running");

        let unavailable = agent_wait_probe_error(ErrorResponse {
            id: "wait".into(),
            error: ErrorBody {
                code: "server_unavailable".into(),
                message: "timed out waiting for app response".into(),
            },
        })
        .unwrap();
        let unavailable: ErrorResponse = serde_json::from_str(&unavailable).unwrap();
        assert_eq!(unavailable.id, "wait");
        assert_eq!(unavailable.error.code, "server_unavailable");
    }

    #[test]
    fn agent_new_rejects_zero_timeouts_and_allows_no_timeout() {
        let params = |timeout_ms| AgentNewParams {
            target: "new".into(),
            timeout_ms,
            dispatch_context: None,
        };
        assert!(!params(Some(0)).timeout_is_valid());
        assert!(params(Some(1)).timeout_is_valid());
        assert!(params(None).timeout_is_valid());
    }

    #[test]
    fn agent_new_settled_outcome_requires_confirmation() {
        fn agent(status: crate::api::schema::AgentStatus) -> crate::api::schema::AgentInfo {
            serde_json::from_value(serde_json::json!({
                "terminal_id": "term",
                "agent": "vibe",
                "agent_status": status,
                "workspace_id": "workspace",
                "tab_id": "tab",
                "pane_id": "pane",
                "focused": false,
                "revision": 0
            }))
            .unwrap()
        }
        for status in [
            crate::api::schema::AgentStatus::Idle,
            crate::api::schema::AgentStatus::Done,
        ] {
            let response = agent_new_settled_outcome("new", agent(status)).unwrap();
            let error: ErrorResponse =
                serde_json::from_str(&response).expect("unconfirmed state is an error");
            assert_eq!(error.id, "new");
            assert_eq!(error.error.code, "agent_new_unconfirmed");
            assert!(error
                .error
                .message
                .contains("final identity-checked pane state"));
            assert!(error.error.message.contains(&format!(
                "\"agent_status\":{}",
                serde_json::to_string(&status).unwrap()
            )));
        }
    }

    #[test]
    fn agent_new_timeout_fallback_does_not_promote_an_unchecked_session() {
        for status in [
            crate::api::schema::AgentStatus::Idle,
            crate::api::schema::AgentStatus::Done,
        ] {
            let current: crate::api::schema::AgentInfo =
                serde_json::from_value(serde_json::json!({
                    "terminal_id": "term",
                    "agent": "vibe",
                    "agent_status": status,
                    "agent_session": {
                        "source": "plugin", "agent": "vibe", "kind": "id", "value": "new-session"
                    },
                    "workspace_id": "workspace",
                    "tab_id": "tab",
                    "pane_id": "pane",
                    "focused": false,
                    "revision": 0
                }))
                .unwrap();
            let response = agent_new_timeout_response("new", &current).unwrap();
            let error: ErrorResponse =
                serde_json::from_str(&response).expect("timeout fallback remains an error");
            assert_eq!(error.error.code, "agent_new_unconfirmed");
            assert!(error.error.message.contains("new-session"));
        }
    }

    #[test]
    fn agent_new_polls_for_session_change_without_status_events() {
        use interprocess::local_socket::traits::Listener as _;

        fn agent(session_id: &str) -> crate::api::schema::AgentInfo {
            serde_json::from_value(serde_json::json!({
                "terminal_id": "term",
                "agent": "vibe",
                "agent_status": crate::api::schema::AgentStatus::Idle,
                "agent_session": {
                    "source": "plugin",
                    "agent": "vibe",
                    "kind": "id",
                    "value": session_id
                },
                "workspace_id": "workspace",
                "tab_id": "tab",
                "pane_id": "pane",
                "focused": false,
                "revision": 0
            }))
            .unwrap()
        }

        static NEXT_SOCKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "herdr-agent-new-poll-{}-{}.sock",
            std::process::id(),
            NEXT_SOCKET.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let listener = crate::ipc::bind_local_listener(&path).unwrap();
        let client = crate::ipc::connect_local_stream(&path).unwrap();
        let mut server = listener.accept().unwrap();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            for session_id in ["session-a", "session-b"] {
                let Some(message) = api_rx.blocking_recv() else {
                    return;
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result: ResponseResult::AgentInfo {
                        agent: agent(session_id),
                    },
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent_new(
            "new".into(),
            "reviewer".into(),
            Some(std::time::Instant::now() + std::time::Duration::from_secs(1)),
            agent("session-a"),
            0,
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .expect("wait remains connected");
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("session-only change should match without status events");
        };
        assert_eq!(agent.agent_status, crate::api::schema::AgentStatus::Idle);
        assert_eq!(agent.session_id(), Some("session-b"));
        drop(api_tx);
        responder.join().unwrap();
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_new_uses_app_submission_session_as_baseline() {
        use interprocess::local_socket::traits::Listener as _;

        fn agent(session_id: &str) -> crate::api::schema::AgentInfo {
            serde_json::from_value(serde_json::json!({
                "terminal_id": "term",
                "agent": "vibe",
                "agent_status": crate::api::schema::AgentStatus::Idle,
                "agent_session": {
                    "source": "plugin",
                    "agent": "vibe",
                    "kind": "id",
                    "value": session_id
                },
                "workspace_id": "workspace",
                "tab_id": "tab",
                "pane_id": "pane",
                "name": "reviewer",
                "focused": false,
                "revision": 0
            }))
            .unwrap()
        }

        static NEXT_SOCKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "herdr-agent-new-baseline-{}-{}.sock",
            std::process::id(),
            NEXT_SOCKET.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let listener = crate::ipc::bind_local_listener(&path).unwrap();
        let client = crate::ipc::connect_local_stream(&path).unwrap();
        let mut server = listener.accept().unwrap();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut preflight = true;
            while let Some(message) = api_rx.blocking_recv() {
                let result = match message.request.method {
                    Method::AgentNew(_) => ResponseResult::AgentPrompted {
                        agent: agent("session-b"),
                    },
                    Method::AgentGet(_) if preflight => {
                        preflight = false;
                        ResponseResult::AgentInfo {
                            agent: agent("session-a"),
                        }
                    }
                    Method::AgentGet(_) => ResponseResult::AgentInfo {
                        agent: agent("session-b"),
                    },
                    method => panic!("unexpected request: {method:?}"),
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result,
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = agent_new(
            "new".into(),
            AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: Some(200),
                dispatch_context: None,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .expect("agent.new response");
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_new_unconfirmed");
        drop(api_tx);
        responder.join().unwrap();
        drop(client);
        std::fs::remove_file(path).unwrap();
    }
    fn r4_agent(
        status: crate::api::schema::AgentStatus,
        session_id: Option<&str>,
    ) -> crate::api::schema::AgentInfo {
        let agent_session = session_id.map(|value| {
            serde_json::json!({
                "source": "mistral-vibe", "agent": "vibe", "kind": "id", "value": value
            })
        });
        serde_json::from_value(serde_json::json!({
            "terminal_id": "term", "name": "reviewer", "agent": "vibe",
            "agent_status": status, "agent_session": agent_session,
            "workspace_id": "workspace", "tab_id": "tab", "pane_id": "pane",
            "focused": false, "revision": 0
        }))
        .unwrap()
    }

    fn r4_wait_socket_pair() -> (std::path::PathBuf, LocalStream, LocalStream) {
        use interprocess::local_socket::traits::Listener as _;
        static NEXT_SOCKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "herdr-r4-agent-wait-{}-{}.sock",
            std::process::id(),
            NEXT_SOCKET.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let listener = crate::ipc::bind_local_listener(&path).unwrap();
        let client = crate::ipc::connect_local_stream(&path).unwrap();
        let server = listener.accept().unwrap();
        (path, client, server)
    }

    fn r4_push_working(hub: &EventHub) {
        hub.push(EventEnvelope {
            event: EventKind::PaneAgentStatusChanged,
            data: EventData::PaneAgentStatusChanged {
                pane_id: "pane".into(),
                workspace_id: "workspace".into(),
                agent_status: crate::api::schema::AgentStatus::Working,
                blocked_summary: None,

                agent: Some("vibe".into()),
                title: None,
                display_agent: None,
                state_labels: std::collections::HashMap::new(),
            },
        });
    }

    fn assert_r4_working_to_idle_unconfirmed(session_id: Option<&'static str>) {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            while let Some(message) = api_rx.blocking_recv() {
                assert!(matches!(message.request.method, Method::AgentGet(_)));
                gets += 1;
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result: ResponseResult::AgentInfo {
                        agent: r4_agent(crate::api::schema::AgentStatus::Idle, session_id),
                    },
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            gets
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent_new(
            "new".into(),
            "reviewer".into(),
            Some(std::time::Instant::now() + std::time::Duration::from_secs(1)),
            r4_agent(crate::api::schema::AgentStatus::Working, session_id),
            0,
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_new_unconfirmed");
        assert!(error
            .error
            .message
            .contains("final identity-checked pane state"));
        assert!(error.error.message.contains("\"agent_status\":\"idle\""));
        drop(api_tx);
        assert!(responder.join().unwrap() >= 2);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_new_working_to_idle_with_unchanged_session_is_unconfirmed() {
        assert_r4_working_to_idle_unconfirmed(Some("same-session"));
    }

    #[test]
    fn agent_new_working_to_idle_without_session_ids_is_unconfirmed() {
        assert_r4_working_to_idle_unconfirmed(None);
    }

    #[test]
    fn agent_new_waits_for_session_report_beyond_five_seconds() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            while let Some(message) = api_rx.blocking_recv() {
                assert!(matches!(message.request.method, Method::AgentGet(_)));
                let session_id = if started.elapsed() >= std::time::Duration::from_millis(5_100) {
                    "new-session"
                } else {
                    "old-session"
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result: ResponseResult::AgentInfo {
                        agent: r4_agent(crate::api::schema::AgentStatus::Idle, Some(session_id)),
                    },
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let started = std::time::Instant::now();
        let response = wait_for_agent_new(
            "new".into(),
            "reviewer".into(),
            Some(started + std::time::Duration::from_secs(7)),
            r4_agent(crate::api::schema::AgentStatus::Idle, Some("old-session")),
            0,
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        assert!(started.elapsed() >= std::time::Duration::from_secs(5));
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected confirmed agent state")
        };
        assert_eq!(agent.session_id(), Some("new-session"));
        drop(api_tx);
        responder.join().unwrap();
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_wait_final_probe_observes_state_at_cutoff() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let event_hub = EventHub::default();
        let responder_hub = event_hub.clone();
        let responder = std::thread::spawn(move || {
            let mut cutoff = None;
            let mut gets = 0;
            while let Some(message) = api_rx.blocking_recv() {
                assert!(matches!(message.request.method, Method::AgentGet(_)));
                gets += 1;
                let now = std::time::Instant::now();
                if cutoff.is_none() {
                    cutoff = Some(now + std::time::Duration::from_millis(250));
                    r4_push_working(&responder_hub);
                }
                let status = if now >= cutoff.unwrap() {
                    crate::api::schema::AgentStatus::Idle
                } else {
                    crate::api::schema::AgentStatus::Working
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result: ResponseResult::AgentInfo {
                        agent: r4_agent(status, Some("session")),
                    },
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            gets
        });
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent(
            "wait".into(),
            crate::api::schema::AgentWaitParams {
                target: "reviewer".into(),
                until: vec![crate::api::schema::AgentStatus::Idle],
                timeout_ms: Some(300),
                wait_children: false,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected final idle state")
        };
        assert_eq!(agent.agent_status, crate::api::schema::AgentStatus::Idle);
        drop(api_tx);
        assert!(responder.join().unwrap() >= 3);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_prompt_final_probe_observes_state_at_cutoff() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let event_hub = EventHub::default();
        let responder_hub = event_hub.clone();
        let responder = std::thread::spawn(move || {
            let mut cutoff = None;
            let mut gets = 0;
            while let Some(message) = api_rx.blocking_recv() {
                let result = match message.request.method {
                    Method::AgentGet(_) => {
                        gets += 1;
                        let now = std::time::Instant::now();
                        if cutoff.is_none() {
                            cutoff = Some(now + std::time::Duration::from_millis(250));
                        }
                        let status = if now >= cutoff.unwrap() {
                            crate::api::schema::AgentStatus::Idle
                        } else {
                            crate::api::schema::AgentStatus::Working
                        };
                        ResponseResult::AgentInfo {
                            agent: r4_agent(status, Some("session")),
                        }
                    }
                    Method::AgentPrompt(_) => {
                        r4_push_working(&responder_hub);
                        ResponseResult::AgentPrompted {
                            agent: r4_agent(
                                crate::api::schema::AgentStatus::Working,
                                Some("session"),
                            ),
                        }
                    }
                    method => panic!("unexpected waiter request: {method:?}"),
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result,
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            gets
        });
        let running = Arc::new(AtomicBool::new(true));
        let response = prompt_agent(
            "prompt".into(),
            crate::api::schema::AgentPromptParams {
                target: "reviewer".into(),
                text: "payload".into(),
                wait: Some(crate::api::schema::AgentPromptWaitOptions {
                    until: vec![crate::api::schema::AgentStatus::Idle],
                    timeout_ms: Some(300),
                    submission_deadline: None,
                }),
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentPrompted { agent } = success.result else {
            panic!("expected final prompted idle state")
        };
        assert_eq!(agent.agent_status, crate::api::schema::AgentStatus::Idle);
        drop(api_tx);
        assert!(responder.join().unwrap() >= 3);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_new_final_probe_observes_session_change_at_cutoff() {
        let (path, client, server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let (final_probe_tx, final_probe_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let started = std::time::Instant::now();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            let mut mutations = 0;
            while let Some(message) = api_rx.blocking_recv() {
                let result = match message.request.method {
                    Method::AgentGet(_) => {
                        gets += 1;
                        let session = if gets == 3 {
                            assert!(started.elapsed() >= std::time::Duration::from_millis(300));
                            final_probe_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                            "new-session"
                        } else {
                            "old-session"
                        };
                        ResponseResult::AgentInfo {
                            agent: r4_agent(crate::api::schema::AgentStatus::Idle, Some(session)),
                        }
                    }
                    Method::AgentNew(_) => {
                        mutations += 1;
                        ResponseResult::AgentPrompted {
                            agent: r4_agent(
                                crate::api::schema::AgentStatus::Idle,
                                Some("old-session"),
                            ),
                        }
                    }
                    method => panic!("unexpected waiter request: {method:?}"),
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result,
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            (gets, mutations)
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let worker_event_hub = event_hub.clone();
        let worker_api_tx = api_tx.clone();
        let worker = std::thread::spawn(move || {
            let mut server = server;
            agent_new(
                "new".into(),
                AgentNewParams {
                    target: "reviewer".into(),
                    timeout_ms: Some(300),
                    dispatch_context: None,
                },
                &mut server,
                &worker_api_tx,
                &worker_event_hub,
                &running,
            )
        });
        drop(api_tx);
        let final_probe_entered = final_probe_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .is_ok();
        let _ = release_tx.send(());
        assert!(
            final_probe_entered,
            "the grace probe should be gated before its response"
        );
        let response = worker.join().unwrap().unwrap().unwrap();
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected final confirmed state")
        };
        assert_eq!(agent.session_id(), Some("new-session"));
        let (gets, mutations) = responder.join().unwrap();
        assert_eq!(gets, 3);
        assert_eq!(mutations, 1);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_new_ack_timeout_reads_once_and_never_confirms_diagnostic_change() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            let mut mutations = 0;
            let mut held_ack = None;
            while let Some(message) = api_rx.blocking_recv() {
                match message.request.method {
                    Method::AgentGet(_) => {
                        gets += 1;
                        let session = if gets == 1 {
                            "old-session"
                        } else {
                            "changed-diagnostic-session"
                        };
                        let response = serde_json::to_string(&SuccessResponse {
                            id: message.request.id,
                            result: ResponseResult::AgentInfo {
                                agent: r4_agent(
                                    crate::api::schema::AgentStatus::Idle,
                                    Some(session),
                                ),
                            },
                        })
                        .unwrap();
                        let _ = message.respond_to.send(response);
                    }
                    Method::AgentNew(_) => {
                        mutations += 1;
                        held_ack = Some(message.respond_to);
                    }
                    method => panic!("unexpected waiter request: {method:?}"),
                }
            }
            drop(held_ack);
            (gets, mutations)
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = agent_new(
            "new".into(),
            AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: Some(150),
                dispatch_context: None,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "timeout");
        assert!(error
            .error
            .message
            .contains("pinned diagnostic state is not confirmation"));
        assert!(error.error.message.contains("changed-diagnostic-session"));
        drop(api_tx);
        let (gets, mutations) = responder.join().unwrap();
        assert_eq!(gets, 2);
        assert_eq!(mutations, 1);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn agent_wait_zero_timeout_returns_matching_initial_snapshot() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let Some(message) = api_rx.blocking_recv() else {
                return 0;
            };
            let response = serde_json::to_string(&SuccessResponse {
                id: message.request.id,
                result: ResponseResult::AgentInfo {
                    agent: r4_agent(crate::api::schema::AgentStatus::Idle, Some("session")),
                },
            })
            .unwrap();
            let _ = message.respond_to.send(response);
            1
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent(
            "wait".into(),
            crate::api::schema::AgentWaitParams {
                target: "reviewer".into(),
                until: vec![crate::api::schema::AgentStatus::Idle],
                timeout_ms: Some(0),
                wait_children: false,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("matching initial state should succeed")
        };
        assert_eq!(agent.agent_status, crate::api::schema::AgentStatus::Idle);
        drop(api_tx);
        assert_eq!(responder.join().unwrap(), 1);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_wait_release_reports_exited_only_when_requested() {
        fn run(until: Vec<crate::api::schema::AgentStatus>) -> String {
            let (path, client, mut server) = r4_wait_socket_pair();
            let (api_tx, mut api_rx) =
                tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
            let event_hub = EventHub::default();
            let responder_hub = event_hub.clone();
            let responder = std::thread::spawn(move || {
                while let Some(message) = api_rx.blocking_recv() {
                    assert!(matches!(message.request.method, Method::AgentGet(_)));
                    let response = serde_json::to_string(&SuccessResponse {
                        id: message.request.id,
                        result: ResponseResult::AgentInfo {
                            agent: r4_agent(
                                crate::api::schema::AgentStatus::Working,
                                Some("session"),
                            ),
                        },
                    })
                    .unwrap();
                    let _ = message.respond_to.send(response);
                    responder_hub.push(EventEnvelope {
                        event: EventKind::PaneAgentDetected,
                        data: EventData::PaneAgentDetected {
                            pane_id: "pane".into(),
                            workspace_id: "workspace".into(),
                            agent: Some("vibe".into()),
                            released: true,
                            final_status: Some(crate::api::schema::AgentStatus::Exited),
                        },
                    });
                }
            });
            let running = Arc::new(AtomicBool::new(true));
            let response = wait_for_agent(
                "wait".into(),
                crate::api::schema::AgentWaitParams {
                    target: "reviewer".into(),
                    until,
                    timeout_ms: Some(500),
                    wait_children: false,
                },
                &mut server,
                &api_tx,
                &event_hub,
                &running,
            )
            .unwrap()
            .unwrap();
            drop(api_tx);
            responder.join().unwrap();
            drop(client);
            std::fs::remove_file(path).unwrap();
            response
        }

        let default = run(Vec::new());
        let error: ErrorResponse = serde_json::from_str(&default).unwrap();
        assert_eq!(error.error.code, "agent_not_running");

        let requested = run(vec![crate::api::schema::AgentStatus::Exited]);
        let success: SuccessResponse = serde_json::from_str(&requested).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected exited agent match");
        };
        assert_eq!(agent.agent_status, crate::api::schema::AgentStatus::Exited);
    }

    #[test]
    fn agent_wait_missing_target_on_final_probe_returns_not_running() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            while let Some(message) = api_rx.blocking_recv() {
                gets += 1;
                let response = if gets == 1 {
                    serde_json::to_string(&SuccessResponse {
                        id: message.request.id,
                        result: ResponseResult::AgentInfo {
                            agent: r4_agent(
                                crate::api::schema::AgentStatus::Working,
                                Some("session"),
                            ),
                        },
                    })
                    .unwrap()
                } else {
                    serde_json::to_string(&ErrorResponse {
                        id: message.request.id,
                        error: ErrorBody {
                            code: "agent_not_found".into(),
                            message: "agent disappeared".into(),
                        },
                    })
                    .unwrap()
                };
                let _ = message.respond_to.send(response);
            }
            gets
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent(
            "wait".into(),
            crate::api::schema::AgentWaitParams {
                target: "reviewer".into(),
                until: vec![crate::api::schema::AgentStatus::Idle],
                timeout_ms: Some(200),
                wait_children: false,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_not_running");
        drop(api_tx);
        assert_eq!(responder.join().unwrap(), 2);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }
    fn assert_default_agent_new_unconfirmed(session_id: Option<&'static str>) {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            let mut mutations = 0;
            while let Some(message) = api_rx.blocking_recv() {
                let result = match message.request.method {
                    Method::AgentGet(_) => {
                        gets += 1;
                        ResponseResult::AgentInfo {
                            agent: r4_agent(crate::api::schema::AgentStatus::Idle, session_id),
                        }
                    }
                    Method::AgentNew(_) => {
                        mutations += 1;
                        ResponseResult::AgentPrompted {
                            agent: r4_agent(crate::api::schema::AgentStatus::Idle, session_id),
                        }
                    }
                    method => panic!("unexpected reset request: {method:?}"),
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result,
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            (gets, mutations)
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = agent_new(
            "new".into(),
            AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: None,
                dispatch_context: None,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_new_unconfirmed");
        assert!(error
            .error
            .message
            .contains("final identity-checked pane state"));
        drop(api_tx);
        let (gets, mutations) = responder.join().unwrap();
        assert!(gets <= 25, "default polling made {gets} agent.get requests");
        assert_eq!(mutations, 1);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_new_default_timeout_reports_unconfirmed_for_equal_session() {
        assert_default_agent_new_unconfirmed(Some("same-session"));
    }

    #[test]
    fn agent_new_default_timeout_reports_unconfirmed_without_session_ids() {
        assert_default_agent_new_unconfirmed(None);
    }

    #[test]
    fn agent_new_observes_delayed_session_after_working_settles() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            while let Some(message) = api_rx.blocking_recv() {
                assert!(matches!(message.request.method, Method::AgentGet(_)));
                gets += 1;
                let session = if gets < 3 {
                    "old-session"
                } else {
                    "new-session"
                };
                let response = serde_json::to_string(&SuccessResponse {
                    id: message.request.id,
                    result: ResponseResult::AgentInfo {
                        agent: r4_agent(crate::api::schema::AgentStatus::Idle, Some(session)),
                    },
                })
                .unwrap();
                let _ = message.respond_to.send(response);
            }
            gets
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = wait_for_agent_new(
            "new".into(),
            "reviewer".into(),
            Some(std::time::Instant::now() + std::time::Duration::from_secs(3)),
            r4_agent(
                crate::api::schema::AgentStatus::Working,
                Some("old-session"),
            ),
            0,
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let success: SuccessResponse = serde_json::from_str(&response).unwrap();
        let ResponseResult::AgentInfo { agent } = success.result else {
            panic!("expected delayed report confirmation")
        };
        assert_eq!(agent.session_id(), Some("new-session"));
        drop(api_tx);
        assert_eq!(responder.join().unwrap(), 3);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn agent_new_ack_timeout_rejects_foreign_identity_diagnostic() {
        let (path, client, mut server) = r4_wait_socket_pair();
        let (api_tx, mut api_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::api::ApiRequestMessage>();
        let responder = std::thread::spawn(move || {
            let mut gets = 0;
            let mut mutations = 0;
            let mut held_ack = None;
            while let Some(message) = api_rx.blocking_recv() {
                match message.request.method {
                    Method::AgentGet(_) => {
                        gets += 1;
                        let mut agent =
                            r4_agent(crate::api::schema::AgentStatus::Idle, Some("same-session"));
                        if gets == 2 {
                            agent.pane_id = "foreign-pane".into();
                        }
                        let response = serde_json::to_string(&SuccessResponse {
                            id: message.request.id,
                            result: ResponseResult::AgentInfo { agent },
                        })
                        .unwrap();
                        let _ = message.respond_to.send(response);
                    }
                    Method::AgentNew(_) => {
                        mutations += 1;
                        held_ack = Some(message.respond_to);
                    }
                    method => panic!("unexpected waiter request: {method:?}"),
                }
            }
            drop(held_ack);
            (gets, mutations)
        });
        let event_hub = EventHub::default();
        let running = Arc::new(AtomicBool::new(true));
        let response = agent_new(
            "new".into(),
            AgentNewParams {
                target: "reviewer".into(),
                timeout_ms: Some(100),
                dispatch_context: None,
            },
            &mut server,
            &api_tx,
            &event_hub,
            &running,
        )
        .unwrap()
        .unwrap();
        let error: ErrorResponse = serde_json::from_str(&response).unwrap();
        assert_eq!(error.error.code, "agent_not_running");
        assert!(error
            .error
            .message
            .contains("agent is no longer running in the target pane"));
        drop(api_tx);
        let (gets, mutations) = responder.join().unwrap();
        assert_eq!(gets, 2);
        assert_eq!(mutations, 1);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn agent_wait_children_requires_zero_for_idle_and_done_but_not_blocked() {
        fn info(
            status: crate::api::schema::AgentStatus,
            busy_children: Option<u32>,
        ) -> crate::api::schema::AgentInfo {
            let mut value = serde_json::json!({"terminal_id":"term","agent_status":status,"workspace_id":"w","tab_id":"t","pane_id":"p","focused":false,"revision":0});
            if let Some(count) = busy_children {
                value["busy_children"] = serde_json::json!(count);
            }
            serde_json::from_value(value).unwrap()
        }
        let until = agent_wait_statuses(Vec::new());
        for status in [
            crate::api::schema::AgentStatus::Idle,
            crate::api::schema::AgentStatus::Done,
        ] {
            for (busy_children, expected) in [(Some(2), false), (Some(0), true), (None, true)] {
                assert_eq!(
                    agent_wait_matches_with_children(
                        &info(status, busy_children),
                        &until,
                        None,
                        true
                    ),
                    expected
                );
            }
        }
        assert!(agent_wait_matches_with_children(
            &info(crate::api::schema::AgentStatus::Blocked, Some(4)),
            &until,
            None,
            true
        ));
    }

    #[test]
    fn agent_wait_asks_for_child_counts_only_when_waiting_on_children() {
        for (with_children, metadata_only) in [(true, false), (false, true)] {
            let (api_tx, mut api_rx) = tokio::sync::mpsc::unbounded_channel();
            let app = std::thread::spawn(move || {
                let message: crate::api::ApiRequestMessage = api_rx.blocking_recv().unwrap();
                let Method::AgentGet(target) = message.request.method else {
                    panic!("expected agent.get");
                };
                message.respond_to.send(String::new()).unwrap();
                target.metadata_only
            });
            let _ = agent_get_children("wait", "agent", &api_tx, None, with_children);
            assert_eq!(app.join().unwrap(), metadata_only);
        }
    }
}

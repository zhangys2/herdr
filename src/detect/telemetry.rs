use super::Agent;
use crate::api::schema::AgentTelemetry;

pub(crate) fn telemetry_text(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty() && !value.chars().any(char::is_control)).then_some(value)
}

pub(crate) fn launch_telemetry(agent: Agent, argv: &[String]) -> AgentTelemetry {
    let mut result = AgentTelemetry::default();
    let mut args = argv.iter().skip(1).map(String::as_str).peekable();
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        let (flag, inline_value) = arg
            .split_once('=')
            .map_or((arg, None), |(flag, value)| (flag, Some(value)));
        let field = match flag {
            "--model" => &mut result.model,
            "--ask-for-approval" if agent == Agent::Codex => &mut result.approval_mode,
            "--permission-mode" if agent == Agent::Claude => &mut result.approval_mode,
            "--auto-approve" | "--dangerously-skip-permissions" | "--full-auto"
                if inline_value.is_none() =>
            {
                result.approval_mode = Some(flag[2..].into());
                continue;
            }
            _ => continue,
        };
        let value = inline_value.or_else(|| args.next_if(|value| !value.starts_with('-')));
        if let Some(value) = value.and_then(telemetry_text) {
            *field = Some(value.into());
        }
    }
    result
}

pub(crate) fn vibe_context_pct(screen: &str) -> Option<u8> {
    let mut lines = screen
        .lines()
        .rev()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    if lines.next()? != ">" {
        return None;
    }
    let value = lines
        .next()?
        .strip_prefix("Usage ")?
        .strip_suffix("% ctx")?;
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|pct| *pct <= 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_telemetry_only_reads_explicit_options() {
        let parse = |agent, args: &[&str]| {
            launch_telemetry(
                agent,
                &args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>(),
            )
        };
        let codex = parse(
            Agent::Codex,
            &[
                "/bin/codex",
                "--full-auto",
                "--ask-for-approval",
                "on-request",
                "--model=first",
                "--model",
                "second",
                "--",
                "--model=not-an-option",
            ],
        );
        assert_eq!(codex.approval_mode.as_deref(), Some("on-request"));
        assert_eq!(codex.model.as_deref(), Some("second"));
        assert_eq!(codex.context_pct, None);
        assert_eq!(
            parse(Agent::Codex, &["codex", "--full-auto", "--model"])
                .approval_mode
                .as_deref(),
            Some("full-auto")
        );
        assert_eq!(
            parse(
                Agent::Claude,
                &["claude", "--model", "--dangerously-skip-permissions"]
            ),
            AgentTelemetry {
                approval_mode: Some("dangerously-skip-permissions".into()),
                ..Default::default()
            }
        );
        assert_eq!(
            parse(Agent::Vibe, &["vibe", "--auto-approve", "--model="])
                .approval_mode
                .as_deref(),
            Some("auto-approve")
        );
        assert!(parse(Agent::Pi, &["pi", "--model", "other\u{1b}name"]).is_empty());
    }

    #[test]
    fn vibe_context_requires_the_usage_footer_at_the_empty_prompt() {
        assert_eq!(
            vibe_context_pct("output\n  Usage 5% ctx  \n > \n\n"),
            Some(5)
        );
        assert_eq!(vibe_context_pct("Usage 0% ctx\n>"), Some(0));
        assert_eq!(vibe_context_pct("Usage 100% ctx\n>"), Some(100));
        for screen in [
            "Usage 101% ctx\n>",
            "Usage +5% ctx\n>",
            "Usage 5% ctx",
            "Usage 5% ctx\nother output\n>",
            "model 5% ctx\n>",
            "Usage 5% ctx\n> typed",
        ] {
            assert_eq!(vibe_context_pct(screen), None, "{screen:?}");
        }
    }
}

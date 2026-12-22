use super::harness::*;

#[test]
fn agent_explain_missing_file_reports_json_error() {
    let base = unique_test_dir();
    let missing = base.join("missing-screen.txt");
    let output = run_named_cli(
        &base.join("config"),
        &base.join("runtime"),
        &[
            "agent",
            "explain",
            "--file",
            missing.to_str().unwrap(),
            "--agent",
            "claude",
            "--json",
        ],
    );

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let error: serde_json::Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["id"], "cli:agent:explain");
    assert_eq!(error["error"]["code"], "agent_explain_file_read_failed");
    assert!(error["error"]["message"]
        .as_str()
        .unwrap()
        .contains(missing.to_str().unwrap()));
}

fn write_delayed_shell_and_fake_pi(
    base: &Path,
    shell_delay_seconds: &str,
) -> (PathBuf, PathBuf, PathBuf) {
    use std::os::unix::fs::PermissionsExt;

    let bin = base.join("bin");
    let delayed_shell = bin.join("delayed-shell");
    let fake_pi = bin.join("pi");
    let invocations = base.join("pi-invocations");
    fs::create_dir_all(&bin).unwrap();
    fs::write(
        &delayed_shell,
        format!("#!/bin/sh\n/bin/sleep {shell_delay_seconds}\nexec /bin/sh\n"),
    )
    .unwrap();
    fs::write(
        &fake_pi,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" >> '{}'\nexport HERDR_AGENT=pi\n'{}' pane report-agent \"$HERDR_PANE_ID\" --source custom:delayed-shell-pi --agent pi --state idle >/dev/null\nwhile IFS= read -r _prompt; do :; done\n",
            invocations.display(),
            env!("CARGO_BIN_EXE_herdr"),
        ),
    )
    .unwrap();
    fs::set_permissions(&delayed_shell, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();
    (bin, delayed_shell, invocations)
}

#[test]
fn busy_children_is_get_only_after_agent_start_waits_for_shell_initialization() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let (bin, delayed_shell, invocations) = write_delayed_shell_and_fake_pi(&base, "0.4");
    let config = format!(
        "onboarding = false\n[terminal]\ndefault_shell = {:?}\nshell_mode = \"non_login\"\n",
        delayed_shell.to_str().unwrap()
    );
    let herdr = spawn_herdr_with_config(
        &config_home,
        &runtime_dir,
        &socket_path,
        Some(&bin),
        &config,
    );
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let seed = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let seed_workspace = seed["result"]["workspace"]["workspace_id"]
        .as_str()
        .unwrap();
    let created = run_cli_json(
        &socket_path,
        &[
            "workspace",
            "create",
            "--cwd",
            base.to_str().unwrap(),
            "--no-focus",
        ],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"].as_str().unwrap();
    let terminal_id = created["result"]["root_pane"]["terminal_id"]
        .as_str()
        .unwrap();
    assert!(!created["result"]["root_pane"]["focused"].as_bool().unwrap());

    let started = run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            pane_id,
            "--timeout",
            "8000",
            "--",
            "--no-context-files",
            "--no-skills",
            "--no-extensions",
        ],
    );

    assert_eq!(started["result"]["agent"]["terminal_id"], terminal_id);
    assert_eq!(started["result"]["agent"]["pane_id"], pane_id);
    assert_eq!(started["result"]["agent"]["interactive_ready"], true);
    assert!(
        started["result"]["agent"].get("busy_children").is_none(),
        "agent.start must omit busy_children: {started}"
    );
    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    assert!(
        fetched["result"]["agent"]["busy_children"].is_number(),
        "agent.get should include busy_children for an identified agent: {fetched}"
    );
    assert_eq!(
        fs::read_to_string(&invocations).unwrap(),
        "--no-context-files\n--no-skills\n--no-extensions\n"
    );
    assert_eq!(
        run_cli_json(&socket_path, &["workspace", "list"])["result"]["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|workspace| workspace["workspace_id"] == seed_workspace)
            .unwrap()["focused"],
        true
    );

    cleanup_spawned_herdr(herdr, base);
}

/// Quotes a path for interpolation into a POSIX shell script.
fn sh_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

/// Paths the fake agent script and the test share.
struct FakeVibe {
    bin: PathBuf,
    spawn_child: PathBuf,
    release_child: PathBuf,
    child_pid: PathBuf,
}

fn write_fake_vibe(base: &Path) -> FakeVibe {
    use std::os::unix::fs::PermissionsExt;

    let fake = FakeVibe {
        bin: base.join("bin"),
        spawn_child: base.join("spawn-child"),
        release_child: base.join("release-child"),
        child_pid: base.join("child-pid"),
    };
    let fake_vibe = fake.bin.join("vibe");
    fs::create_dir_all(&fake.bin).unwrap();
    // Starts in session-0 and idles until it reads `/clear`. It then pauses
    // briefly, because `agent new` only confirms a session change that lands
    // after the prompt is acknowledged. If `spawn-child` exists it leaves a
    // background child running until `release-child` appears (bounded to
    // about a minute so a failed test cannot leak it forever) and records the
    // child's pid, and finally reports the new session.
    fs::write(
        &fake_vibe,
        format!(
            "#!/bin/sh\n\
             command -v sleep >/dev/null 2>&1 || {{ echo 'fake vibe: sleep not found on PATH' >&2; exit 127; }}\n\
             herdr={herdr}\n\
             cr=$(printf '\\r')\n\
             export HERDR_AGENT=vibe\n\
             \"$herdr\" pane report-agent \"$HERDR_PANE_ID\" --source mistral-vibe --agent vibe --state idle --seq 1 >/dev/null\n\
             \"$herdr\" pane report-agent-session \"$HERDR_PANE_ID\" --source mistral-vibe --agent vibe --seq 2 --agent-session-id session-0 --session-start-source startup >/dev/null\n\
             n=0\n\
             while IFS= read -r line; do\n\
             line=${{line%\"$cr\"}}\n\
             case \"$line\" in /clear*) ;; *) continue ;; esac\n\
             n=$((n+1))\n\
             sleep 0.5\n\
             if [ -e {spawn} ]; then\n\
             ( i=0; while [ ! -e {release} ] && [ \"$i\" -lt 600 ]; do sleep 0.1; i=$((i+1)); done ) </dev/null >/dev/null 2>&1 &\n\
             echo $! > {pid}\n\
             fi\n\
             \"$herdr\" pane report-agent-session \"$HERDR_PANE_ID\" --source mistral-vibe --agent vibe --seq $((n+2)) --agent-session-id \"session-$n\" >/dev/null\n\
             done\n",
            herdr = sh_quote(Path::new(env!("CARGO_BIN_EXE_herdr"))),
            spawn = sh_quote(&fake.spawn_child),
            release = sh_quote(&fake.release_child),
            pid = sh_quote(&fake.child_pid),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_vibe, fs::Permissions::from_mode(0o755)).unwrap();
    fake
}

/// Owns everything the e2e test spawns, so a failed assertion cannot leak the
/// server, the manual waiter, or the fake agent's background child.
struct WaitChildrenE2e {
    herdr: Option<SpawnedHerdr>,
    base: PathBuf,
    waiter: Option<std::process::Child>,
    child_pid_file: PathBuf,
    release_child: PathBuf,
}

impl Drop for WaitChildrenE2e {
    fn drop(&mut self) {
        if let Some(mut waiter) = self.waiter.take() {
            let _ = waiter.kill();
            let _ = waiter.wait();
        }
        // Let the fake agent's loop exit on its own, and kill it right away.
        let _ = fs::write(&self.release_child, "");
        if let Some(pid) = fs::read_to_string(&self.child_pid_file)
            .ok()
            .and_then(|text| text.trim().parse::<i32>().ok())
            .filter(|pid| *pid > 1)
        {
            // SAFETY: plain signal to a pid this test's fake agent recorded.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        if let Some(herdr) = self.herdr.take() {
            cleanup_spawned_herdr(herdr, self.base.clone());
        }
    }
}

/// Kills and reaps a child on drop, so a failed assertion or a deadline
/// cannot leak a hung CLI process.
struct KillOnDrop(Option<std::process::Child>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Runs the CLI as a child under a wall-clock deadline. On expiry the child is
/// killed and reaped and the test fails with a clear message, instead of
/// hanging in `Command::output()`.
fn run_cli_json_with_deadline(
    socket_path: &Path,
    args: &[&str],
    deadline: Duration,
) -> serde_json::Value {
    let child = Command::new(env!("CARGO_BIN_EXE_herdr"))
        .env("HERDR_SOCKET_PATH", socket_path)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = KillOnDrop(Some(child));
    let finished = wait_until(deadline, Duration::from_millis(50), || {
        guard.0.as_mut().unwrap().try_wait().unwrap().is_some()
    });
    assert!(
        finished,
        "`herdr {}` did not finish within {deadline:?}; killed it",
        args.join(" ")
    );
    let output = guard.0.take().unwrap().wait_with_output().unwrap();
    parse_cli_json_output(args, output)
}

/// Whether the process holds an open unix socket fd. `None` when /proc is not
/// available (non-Linux), so callers can fall back to a time-based wait.
fn process_holds_socket_fd(pid: u32) -> Option<bool> {
    let entries = fs::read_dir(format!("/proc/{pid}/fd")).ok()?;
    Some(entries.flatten().any(|entry| {
        fs::read_link(entry.path())
            .map(|target| target.to_string_lossy().starts_with("socket:"))
            .unwrap_or(false)
    }))
}

#[test]
fn agent_new_then_wait_children_waits_for_child_and_does_not_hang_without_one() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let fake = write_fake_vibe(&base);
    let inherited_path = std::env::var("PATH").unwrap_or_default();
    let path_override = format!("{}:{inherited_path}", fake.bin.display());
    let mut guard = WaitChildrenE2e {
        herdr: None,
        base: base.clone(),
        waiter: None,
        child_pid_file: fake.child_pid.clone(),
        release_child: fake.release_child.clone(),
    };
    guard.herdr = Some(spawn_herdr_with_path(
        &config_home,
        &runtime_dir,
        &socket_path,
        Some(Path::new(&path_override)),
    ));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"].as_str().unwrap();
    run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "vibe",
            "--pane",
            pane_id,
            "--timeout",
            "8000",
        ],
    );

    // No children: wait --wait-children returns promptly after agent new.
    let new = run_cli_json(
        &socket_path,
        &["agent", "new", "worker", "--timeout", "8000"],
    );
    assert_eq!(
        new["result"]["agent"]["agent_session"]["value"],
        "session-1"
    );
    // The CLI timeout is a generous 20 s; the wall-clock assertion is only a
    // backstop well below it, so a loaded box does not flake.
    let waited = run_cli_json_with_deadline(
        &socket_path,
        &[
            "agent",
            "wait",
            "worker",
            "--until",
            "idle",
            "--wait-children",
            "--timeout",
            "20000",
        ],
        Duration::from_secs(10),
    );
    assert_eq!(waited["result"]["agent"]["agent_status"], "idle");
    assert_eq!(waited["result"]["agent"]["busy_children"], 0, "{waited}");

    // A child spawned by the new conversation keeps the wait open until it exits.
    fs::write(&fake.spawn_child, "").unwrap();
    let new = run_cli_json(
        &socket_path,
        &["agent", "new", "worker", "--timeout", "8000"],
    );
    assert_eq!(
        new["result"]["agent"]["agent_session"]["value"],
        "session-2"
    );
    assert!(
        wait_until(Duration::from_secs(5), Duration::from_millis(100), || {
            run_cli_json(&socket_path, &["agent", "get", "worker"])["result"]["agent"]
                ["busy_children"]
                .as_u64()
                .is_some_and(|count| count > 0)
        }),
        "the fake agent's child was never counted as busy"
    );
    let assert_idle_with_busy_child = |when: &str| {
        let agent = run_cli_json(&socket_path, &["agent", "get", "worker"]);
        assert_eq!(
            agent["result"]["agent"]["agent_status"], "idle",
            "{when}: {agent}"
        );
        assert!(
            agent["result"]["agent"]["busy_children"]
                .as_u64()
                .is_some_and(|count| count > 0),
            "{when}: expected busy children: {agent}"
        );
    };
    assert_idle_with_busy_child("before waiting");

    // Without --wait-children the idle agent matches while the child runs.
    let control = run_cli_json(
        &socket_path,
        &[
            "agent",
            "wait",
            "worker",
            "--until",
            "idle",
            "--timeout",
            "2000",
        ],
    );
    assert_eq!(
        control["result"]["agent"]["agent_status"], "idle",
        "{control}"
    );
    // `busy_children` is only populated by `agent get`, so the control wait's
    // snapshot cannot show it; the get above proved the child was busy and a
    // wait without --wait-children matched anyway.

    guard.waiter = Some(
        Command::new(env!("CARGO_BIN_EXE_herdr"))
            .env("HERDR_SOCKET_PATH", &socket_path)
            .args([
                "agent",
                "wait",
                "worker",
                "--until",
                "idle",
                "--wait-children",
                "--timeout",
                "30000",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    // Prove the waiter reached the server before the child is released. The
    // server exposes no waiter registry, so use the strongest evidence
    // available from outside: the waiter process holds an open socket to the
    // server (it connects only to send its wait request), and is still running
    // after that. Without /proc, fall back to the time-based wait alone.
    let waiter_pid = guard.waiter.as_ref().unwrap().id();
    if process_holds_socket_fd(waiter_pid).is_some() {
        assert!(
            wait_until(Duration::from_secs(10), Duration::from_millis(20), || {
                process_holds_socket_fd(waiter_pid) == Some(true)
            }),
            "the waiter never connected to the server"
        );
    }
    thread::sleep(Duration::from_millis(1500));
    assert!(
        guard.waiter.as_mut().unwrap().try_wait().unwrap().is_none(),
        "wait --wait-children returned while the child was still running"
    );
    assert_idle_with_busy_child("after waiting 1.5s");

    fs::write(&fake.release_child, "").unwrap();
    let finished = wait_until(Duration::from_secs(10), Duration::from_millis(100), || {
        guard.waiter.as_mut().unwrap().try_wait().unwrap().is_some()
    });
    if !finished {
        let _ = guard.waiter.as_mut().unwrap().kill();
    }
    let output = guard.waiter.take().unwrap().wait_with_output().unwrap();
    assert!(
        finished && output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let waited: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(waited["result"]["agent"]["agent_status"], "idle");
    assert_eq!(waited["result"]["agent"]["busy_children"], 0, "{waited}");
}

#[test]
fn agent_start_stops_retrying_when_the_pane_shell_stays_busy() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let (bin, delayed_shell, invocations) = write_delayed_shell_and_fake_pi(&base, "2.3");
    let config = format!(
        "onboarding = false\n[terminal]\ndefault_shell = {:?}\nshell_mode = \"non_login\"\n",
        delayed_shell.to_str().unwrap()
    );
    let herdr = spawn_herdr_with_config(
        &config_home,
        &runtime_dir,
        &socket_path,
        Some(&bin),
        &config,
    );
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"].as_str().unwrap();

    let started_at = Instant::now();
    let unavailable = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            pane_id,
            "--timeout",
            "8000",
        ],
    );
    assert_eq!(unavailable.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&unavailable.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_pane_busy");
    assert!(started_at.elapsed() >= Duration::from_secs(2));
    assert!(started_at.elapsed() < Duration::from_secs(4));
    assert!(!invocations.exists());

    let retried = run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            pane_id,
            "--timeout",
            "8000",
        ],
    );
    assert_eq!(retried["result"]["type"], "agent_started");
    assert_eq!(fs::read_to_string(&invocations).unwrap(), "\n");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_command_works() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    let captured_args = base.join("pi-args");
    let captured_prompts = base.join("pi-prompts");
    fs::create_dir_all(&bin).unwrap();
    let fake_pi = bin.join("pi");
    fs::write(
        &fake_pi,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}'\nexport HERDR_AGENT=pi\n'{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state idle >/dev/null\nwhile IFS= read -r prompt; do\n  case \"$prompt\" in\n    \"do not transition\") continue ;;\n    \"done churn\")\n      '{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state done >/dev/null\n      '{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state idle >/dev/null\n      continue\n      ;;\n    \"session churn\")\n      '{1}' pane report-agent-session \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --agent-session-id replacement >/dev/null\n      continue\n      ;;\n    \"block after submit\")\n      '{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state blocked >/dev/null\n      continue\n      ;;\n  esac\n  '{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state working >/dev/null\n  '{1}' pane report-agent \"$HERDR_PANE_ID\" --source custom:fake-pi --agent pi --state idle >/dev/null\n  printf '%s\\n' \"$prompt\" >> '{2}'\ndone\n",
            captured_args.display(),
            env!("CARGO_BIN_EXE_herdr"),
            captured_prompts.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    run_cli_json(&socket_path, &["pane", "rename", &pane_id, "shell-pane"]);
    let before = run_cli_json(&socket_path, &["pane", "list"]);
    let before_topology = pane_topology_snapshot(&before);

    let missing = run_cli(
        &socket_path,
        &[
            "agent", "start", "missing", "--kind", "pi", "--pane", "w999:p1",
        ],
    );
    assert_eq!(missing.status.code(), Some(1));
    let missing: serde_json::Value = serde_json::from_slice(&missing.stderr).unwrap();
    assert_eq!(missing["error"]["code"], "agent_pane_not_found");
    assert_eq!(
        pane_topology_snapshot(&run_cli_json(&socket_path, &["pane", "list"])),
        before_topology
    );

    for unsafe_arg in ["tab\tcompletion", "escape\x1b[201~"] {
        let rejected = run_cli(
            &socket_path,
            &[
                "agent",
                "start",
                "invalid-argument",
                "--kind",
                "pi",
                "--pane",
                &pane_id,
                "--",
                unsafe_arg,
            ],
        );
        assert_eq!(rejected.status.code(), Some(1));
        let error: serde_json::Value = serde_json::from_slice(&rejected.stderr).unwrap();
        assert_eq!(error["error"]["code"], "invalid_agent_argument");
    }

    for invalid_timeout in ["3000", "300001", "18446744073709551615"] {
        let rejected = run_cli(
            &socket_path,
            &[
                "agent",
                "start",
                "invalid-timeout",
                "--kind",
                "pi",
                "--pane",
                &pane_id,
                "--timeout",
                invalid_timeout,
            ],
        );
        assert_eq!(rejected.status.code(), Some(1));
        let error: serde_json::Value = serde_json::from_slice(&rejected.stderr).unwrap();
        assert_eq!(error["error"]["code"], "invalid_agent_timeout");
    }

    let started = run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "main",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
            "--timeout",
            "8000",
            "--",
            "--name",
            "scratch",
            "--no-session",
        ],
    );
    assert_eq!(started["result"]["type"], "agent_started");
    assert_eq!(started["result"]["agent"]["name"], "main");
    assert_eq!(started["result"]["agent"]["agent"], "pi");
    assert_eq!(started["result"]["agent"]["pane_id"], pane_id);
    assert_eq!(
        run_cli_json(&socket_path, &["pane", "get", &pane_id])["result"]["pane"]["label"],
        "shell-pane"
    );
    assert_eq!(started["result"]["argv"][0], "pi");
    assert_eq!(started["result"]["argv"][1], "--name");
    assert_eq!(started["result"]["argv"][2], "scratch");
    assert_eq!(started["result"]["argv"][3], "--no-session");
    assert_eq!(
        fs::read_to_string(&captured_args).unwrap(),
        "--name\nscratch\n--no-session\n"
    );

    let literal_flag_prompt = run_cli(&socket_path, &["agent", "prompt", "main", "--wait"]);
    assert!(
        literal_flag_prompt.status.success(),
        "flag-shaped prompt was not treated literally: {}",
        String::from_utf8_lossy(&literal_flag_prompt.stderr)
    );
    let literal_flag_prompt: serde_json::Value =
        serde_json::from_slice(&literal_flag_prompt.stdout).unwrap();
    assert_eq!(literal_flag_prompt["result"]["type"], "agent_prompted");
    assert!(wait_until(
        Duration::from_secs(2),
        Duration::from_millis(25),
        || captured_prompts.exists()
    ));

    let after = run_cli_json(&socket_path, &["pane", "list"]);
    assert_eq!(pane_topology_snapshot(&after), before_topology);

    let prompts_before_blocked = fs::read(&captured_prompts).unwrap();
    let blocked_report = run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_id,
            "--source",
            "custom:fake-pi",
            "--agent",
            "pi",
            "--state",
            "blocked",
        ],
    );
    assert!(blocked_report.status.success());
    assert_eq!(
        run_cli_json(&socket_path, &["agent", "get", "main"])["result"]["agent"]["agent_status"],
        "blocked"
    );

    let blocked_prompt = run_cli(
        &socket_path,
        &[
            "agent",
            "prompt",
            "main",
            "must not be submitted",
            "--wait",
            "--timeout",
            "2000",
        ],
    );
    assert_eq!(blocked_prompt.status.code(), Some(1));
    let blocked_prompt: serde_json::Value = serde_json::from_slice(&blocked_prompt.stderr).unwrap();
    assert_eq!(blocked_prompt["error"]["code"], "agent_blocked");
    thread::sleep(Duration::from_millis(400));
    assert_eq!(fs::read(&captured_prompts).unwrap(), prompts_before_blocked);

    let report_agent = |state| {
        run_cli(
            &socket_path,
            &[
                "pane",
                "report-agent",
                &pane_id,
                "--source",
                "custom:fake-pi",
                "--agent",
                "pi",
                "--state",
                state,
            ],
        )
        .status
        .success()
    };
    let prompt_wait = |prompt, timeout| {
        run_cli(
            &socket_path,
            &[
                "agent",
                "prompt",
                "main",
                prompt,
                "--wait",
                "--timeout",
                timeout,
            ],
        )
    };

    assert!(report_agent("idle"));
    let stale_idle = prompt_wait("do not transition", "500");
    assert_eq!(stale_idle.status.code(), Some(1));
    let stale_idle: serde_json::Value = serde_json::from_slice(&stale_idle.stderr).unwrap();
    assert_eq!(stale_idle["error"]["code"], "timeout");

    let stalled = prompt_wait("do not transition", "6000");
    assert_eq!(stalled.status.code(), Some(1));
    let stalled: serde_json::Value = serde_json::from_slice(&stalled.stderr).unwrap();
    assert_eq!(stalled["error"]["code"], "agent_prompt_stalled");
    assert!(stalled["error"]["message"]
        .as_str()
        .is_some_and(|message| message.contains("no observed working or blocked state")));

    for prompt in ["done churn", "session churn"] {
        let settled_only = prompt_wait(prompt, "500");
        assert_eq!(settled_only.status.code(), Some(1));
        let settled_only: serde_json::Value = serde_json::from_slice(&settled_only.stderr).unwrap();
        assert_eq!(settled_only["error"]["code"], "timeout");
    }

    let blocked_after_submit = prompt_wait("block after submit", "2000");
    assert!(blocked_after_submit.status.success());
    let blocked_after_submit: serde_json::Value =
        serde_json::from_slice(&blocked_after_submit.stdout).unwrap();
    assert_eq!(
        blocked_after_submit["result"]["agent"]["agent_status"],
        "blocked"
    );
    assert!(report_agent("idle"));
    assert!(report_agent("working"));
    let already_working = prompt_wait("finish active", "2000");
    assert!(already_working.status.success());

    let prompted = prompt_wait("Review this diff", "2000");
    assert!(
        prompted.status.success(),
        "prompt failed: {}",
        String::from_utf8_lossy(&prompted.stderr)
    );
    let prompted: serde_json::Value = serde_json::from_slice(&prompted.stdout).unwrap();
    assert_eq!(prompted["result"]["type"], "agent_prompted");

    let duplicate = run_cli(
        &socket_path,
        &["agent", "start", "main", "--kind", "pi", "--pane", &pane_id],
    );
    assert!(!duplicate.status.success());
    let duplicate_json: serde_json::Value = serde_json::from_slice(&duplicate.stderr).unwrap();
    assert_eq!(duplicate_json["error"]["code"], "agent_name_taken");

    let busy = run_cli(
        &socket_path,
        &[
            "agent", "start", "second", "--kind", "pi", "--pane", &pane_id,
        ],
    );
    assert!(!busy.status.success());
    let busy_json: serde_json::Value = serde_json::from_slice(&busy.stderr).unwrap();
    assert_eq!(busy_json["error"]["code"], "agent_pane_busy");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_fails_fast_when_pane_cwd_is_missing_and_reports_cwd_exists() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let cwd_a = base.join("cwd-a");
    let cwd_b = base.join("cwd-b");
    fs::create_dir_all(&cwd_a).unwrap();
    fs::create_dir_all(&cwd_b).unwrap();
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));

    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", cwd_a.to_str().unwrap()],
    );
    let pane_a = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(created["result"]["root_pane"]["cwd_exists"], true);

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_a,
            "--source",
            "custom:cwd",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    let agent = run_cli_json(&socket_path, &["agent", "get", &pane_a]);
    assert_eq!(agent["result"]["agent"]["cwd_exists"], true);
    let list = run_cli_json(&socket_path, &["agent", "list"]);
    assert_eq!(list["result"]["agents"][0]["cwd_exists"], true);

    fs::remove_dir_all(&cwd_a).unwrap();
    let pane = run_cli_json(&socket_path, &["pane", "get", &pane_a]);
    assert_eq!(pane["result"]["pane"]["cwd_exists"], false);
    let agent = run_cli_json(&socket_path, &["agent", "get", &pane_a]);
    assert_eq!(agent["result"]["agent"]["cwd_exists"], false);
    let list = run_cli_json(&socket_path, &["agent", "list"]);
    assert_eq!(list["result"]["agents"][0]["cwd_exists"], false);

    let created_b = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", cwd_b.to_str().unwrap()],
    );
    let pane_b = created_b["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    fs::remove_dir_all(&cwd_b).unwrap();
    let started_at = Instant::now();
    let failed = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            &pane_b,
            "--timeout",
            "8000",
        ],
    );
    let elapsed = started_at.elapsed();
    assert_eq!(failed.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&failed.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_cwd_missing");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(message.contains(&pane_b), "{message}");
    assert!(message.contains("does not exist"), "{message}");
    assert!(
        elapsed < Duration::from_secs(2),
        "agent start should fail fast when cwd is missing, took {elapsed:?}"
    );

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_rejects_a_shell_replaced_by_a_foreground_program() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let topology = pane_topology_snapshot(&run_cli_json(&socket_path, &["pane", "list"]));
    assert!(
        run_cli(&socket_path, &["pane", "run", &pane_id, "exec sleep 5"])
            .status
            .success()
    );
    thread::sleep(Duration::from_millis(150));

    let started = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
            "--timeout",
            "4000",
        ],
    );
    assert_eq!(started.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&started.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_pane_busy");
    assert_eq!(
        pane_topology_snapshot(&run_cli_json(&socket_path, &["pane", "list"])),
        topology
    );

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_timeout_releases_the_name_for_reuse() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let fake_pi = bin.join("pi");
    fs::write(
        &fake_pi,
        "#!/bin/sh\nunset HERDR_AGENT\nexec /bin/sleep 20\n",
    )
    .unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let split = run_cli_json(
        &socket_path,
        &["pane", "split", &pane_id, "--direction", "right"],
    );
    let reuse_pane_id = split["result"]["pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &reuse_pane_id,
            "--source",
            "custom:reuse",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());

    let started = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
            "--timeout",
            "3100",
        ],
    );
    assert_eq!(started.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&started.stderr).unwrap();
    assert_eq!(error["error"]["code"], "timeout");

    let reused = run_cli(&socket_path, &["agent", "rename", &reuse_pane_id, "worker"]);
    assert!(
        reused.status.success(),
        "name was not released: {}",
        String::from_utf8_lossy(&reused.stderr)
    );

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_reports_detected_kind_mismatch_before_released_name() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let fake_pi = bin.join("pi");
    fs::write(
        &fake_pi,
        "#!/bin/sh\nHERDR_AGENT=codex exec /bin/sleep 10\n",
    )
    .unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let split = run_cli_json(
        &socket_path,
        &["pane", "split", &pane_id, "--direction", "right"],
    );
    let reuse_pane_id = split["result"]["pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();

    let started = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
            "--timeout",
            "5000",
        ],
    );
    assert_eq!(started.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&started.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_kind_mismatch");

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &reuse_pane_id,
            "--source",
            "custom:reuse",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    let reused = run_cli(&socket_path, &["agent", "rename", &reuse_pane_id, "worker"]);
    assert!(reused.status.success());

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_follows_its_named_terminal_when_the_pane_moves() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let fake_pi = bin.join("pi");
    fs::write(&fake_pi, "#!/bin/sh\nHERDR_AGENT=pi exec /bin/sleep 10\n").unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let first = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let start_socket = socket_path.clone();
    let start_pane = first.clone();
    let starter = thread::spawn(move || {
        run_cli(
            &start_socket,
            &[
                "agent",
                "start",
                "worker",
                "--kind",
                "pi",
                "--pane",
                &start_pane,
                "--timeout",
                "8000",
            ],
        )
    });
    assert!(wait_until(
        Duration::from_secs(2),
        Duration::from_millis(25),
        || run_cli(&socket_path, &["agent", "get", "worker"])
            .status
            .success()
    ));

    let moved = run_cli(
        &socket_path,
        &[
            "pane",
            "move",
            &first,
            "--new-workspace",
            "--label",
            "moved",
            "--no-focus",
        ],
    );
    assert!(
        moved.status.success(),
        "move failed: {}",
        String::from_utf8_lossy(&moved.stderr)
    );

    let started = starter.join().unwrap();
    assert!(
        started.status.success(),
        "start failed after swap: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    let started: serde_json::Value = serde_json::from_slice(&started.stdout).unwrap();
    assert_ne!(started["result"]["agent"]["pane_id"], first);

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_start_and_rename_reject_invalid_names() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let expected_message = "agent name must start with a lowercase letter and contain only lowercase letters, digits, '-' or '_' (1-32 characters)";

    let started = run_cli(
        &socket_path,
        &[
            "agent",
            "start",
            "reviewer one",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
        ],
    );
    assert_eq!(started.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&started.stderr).unwrap();
    assert_eq!(error["error"]["code"], "invalid_agent_name");
    assert_eq!(error["error"]["message"], expected_message);

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_id,
            "--source",
            "custom:name",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    let renamed = run_cli(&socket_path, &["agent", "rename", &pane_id, "reviewer one"]);
    assert_eq!(renamed.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&renamed.stderr).unwrap();
    assert_eq!(error["error"]["code"], "invalid_agent_name");
    assert_eq!(error["error"]["message"], expected_message);

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_commands_work() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");

    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));

    let created = run_cli(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    assert!(created.status.success());
    let created_json: serde_json::Value = serde_json::from_slice(&created.stdout).unwrap();
    let root_pane_id = created_json["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let terminal_id = created_json["result"]["root_pane"]["terminal_id"]
        .as_str()
        .unwrap()
        .to_string();

    let reported = run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &root_pane_id,
            "--source",
            "custom:test",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    );
    assert!(reported.status.success());
    let renamed = run_cli(&socket_path, &["agent", "rename", &root_pane_id, "worker"]);
    assert!(renamed.status.success());

    let listed = run_cli_json(&socket_path, &["agent", "list"]);
    assert_eq!(listed["result"]["type"], "agent_list");
    assert_eq!(listed["result"]["agents"][0]["terminal_id"], terminal_id);
    assert_eq!(listed["result"]["agents"][0]["name"], "worker");

    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    assert_eq!(fetched["result"]["agent"]["pane_id"], root_pane_id);
    let waited = run_cli_json(
        &socket_path,
        &["agent", "wait", "worker", "--timeout", "100"],
    );
    assert_eq!(waited["result"]["agent"]["pane_id"], root_pane_id);

    // A stale semantic report must not allow prompt text into the resumed shell.
    let prompted = run_cli(
        &socket_path,
        &["agent", "prompt", "worker", "echo prompt-must-not-run"],
    );
    assert_eq!(prompted.status.code(), Some(1));
    let prompted_json: serde_json::Value = serde_json::from_slice(&prompted.stderr).unwrap();
    assert_eq!(prompted_json["error"]["code"], "agent_not_ready");

    let working = run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &root_pane_id,
            "--source",
            "custom:wait",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    );
    assert!(working.status.success());
    let blocked_socket = socket_path.clone();
    let blocked_pane = root_pane_id.clone();
    let blocked_transition = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        let blocked = run_cli(
            &blocked_socket,
            &[
                "pane",
                "report-agent",
                &blocked_pane,
                "--source",
                "custom:wait",
                "--agent",
                "pi",
                "--state",
                "blocked",
            ],
        );
        assert!(blocked.status.success());
    });
    let waited = run_cli_json(
        &socket_path,
        &["agent", "wait", "worker", "--timeout", "2000"],
    );
    blocked_transition.join().unwrap();
    assert_eq!(waited["result"]["agent"]["agent_status"], "blocked");
    let immediate_blocked =
        run_cli_json(&socket_path, &["agent", "wait", "worker", "--timeout", "1"]);
    assert_eq!(
        immediate_blocked["result"]["agent"]["agent_status"],
        "blocked"
    );

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &root_pane_id,
            "--source",
            "custom:wait",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    let idle_socket = socket_path.clone();
    let idle_pane = root_pane_id.clone();
    let idle_transition = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        assert!(run_cli(
            &idle_socket,
            &[
                "pane",
                "report-agent",
                &idle_pane,
                "--source",
                "custom:wait",
                "--agent",
                "pi",
                "--state",
                "idle",
            ],
        )
        .status
        .success());
    });
    let idle_wait = run_cli_json(
        &socket_path,
        &["agent", "wait", "worker", "--timeout", "2000"],
    );
    idle_transition.join().unwrap();
    assert!(matches!(
        idle_wait["result"]["agent"]["agent_status"].as_str(),
        Some("idle" | "done")
    ));

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &root_pane_id,
            "--source",
            "custom:wait",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    let timed_out = run_cli(
        &socket_path,
        &["agent", "wait", "worker", "--timeout", "100"],
    );
    assert_eq!(timed_out.status.code(), Some(1));
    let timeout: serde_json::Value = serde_json::from_slice(&timed_out.stderr).unwrap();
    assert_eq!(timeout["error"]["code"], "timeout");

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &root_pane_id,
            "--source",
            "custom:wait",
            "--agent",
            "pi",
            "--state",
            "unknown",
        ],
    )
    .status
    .success());
    let unknown = run_cli_json(
        &socket_path,
        &[
            "agent",
            "wait",
            "worker",
            "--until",
            "unknown",
            "--timeout",
            "1000",
        ],
    );
    assert_eq!(unknown["result"]["agent"]["agent_status"], "unknown");

    let pane_read = run_cli(
        &socket_path,
        &["pane", "read", &root_pane_id, "--source", "visible"],
    );
    let agent_read = run_cli(
        &socket_path,
        &["agent", "read", &root_pane_id, "--source", "visible"],
    );
    assert!(pane_read.status.success());
    assert!(agent_read.status.success());
    assert_eq!(agent_read.stdout, pane_read.stdout);

    let missing_read = run_cli(&socket_path, &["agent", "read", "missing"]);
    assert_eq!(missing_read.status.code(), Some(1));
    let missing_read: serde_json::Value = serde_json::from_slice(&missing_read.stderr).unwrap();
    assert_eq!(missing_read["error"]["code"], "agent_not_found");

    let sent = run_cli(&socket_path, &["agent", "send-keys", "worker", "enter"]);
    assert_eq!(sent.status.code(), Some(1));
    let sent: serde_json::Value = serde_json::from_slice(&sent.stderr).unwrap();
    assert_eq!(sent["error"]["code"], "agent_not_ready");

    let agent_renamed = run_cli_json(&socket_path, &["agent", "rename", "worker", "reviewer"]);
    assert_eq!(agent_renamed["result"]["agent"]["name"], "reviewer");

    let focused = run_cli_json(&socket_path, &["agent", "focus", "reviewer"]);
    assert_eq!(focused["result"]["agent"]["focused"], true);

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_wait_returns_immediately_for_unseen_done_agent() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));

    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let first = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let workspace_id = created["result"]["workspace"]["workspace_id"]
        .as_str()
        .unwrap();
    let second_tab = run_cli_json(
        &socket_path,
        &["tab", "create", "--workspace", workspace_id],
    );
    let second_tab_id = second_tab["result"]["tab"]["tab_id"].as_str().unwrap();
    assert_ne!(second_tab_id, "w1:t1");
    assert!(run_cli(&socket_path, &["tab", "focus", second_tab_id])
        .status
        .success());
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &first,
            "--source",
            "custom:done",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    assert!(
        run_cli(&socket_path, &["agent", "rename", &first, "worker"])
            .status
            .success()
    );
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &first,
            "--source",
            "custom:done",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());

    let waited = run_cli_json(&socket_path, &["agent", "wait", "worker", "--timeout", "1"]);
    assert_eq!(waited["result"]["agent"]["agent_status"], "done");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_wait_tolerates_detection_uncertainty_and_pane_target_rename() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_id,
            "--source",
            "custom:uncertain",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    assert!(
        run_cli(&socket_path, &["agent", "rename", &pane_id, "worker"])
            .status
            .success()
    );

    let wait_socket = socket_path.clone();
    let waiter = thread::spawn(move || {
        run_cli(
            &wait_socket,
            &[
                "agent",
                "wait",
                "worker",
                "--until",
                "unknown",
                "--timeout",
                "2000",
            ],
        )
    });
    thread::sleep(Duration::from_millis(150));
    let cleared = send_request(
        &socket_path,
        &format!(
            r#"{{"id":"agent_wait_uncertain","method":"pane.clear_agent_authority","params":{{"pane_id":"{}","source":"custom:uncertain"}}}}"#,
            pane_id
        ),
    );
    assert_eq!(cleared["result"]["type"], "ok");
    let waited = waiter.join().unwrap();
    assert!(
        waited.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&waited.stderr)
    );
    let waited: serde_json::Value = serde_json::from_slice(&waited.stdout).unwrap();
    assert_eq!(waited["result"]["agent"]["agent_status"], "unknown");
    assert_eq!(waited["result"]["agent"]["name"], "worker");

    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_id,
            "--source",
            "custom:return",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    let wait_socket = socket_path.clone();
    let wait_pane = pane_id.clone();
    let waiter = thread::spawn(move || {
        run_cli(
            &wait_socket,
            &[
                "agent",
                "wait",
                &wait_pane,
                "--until",
                "idle",
                "--timeout",
                "2000",
            ],
        )
    });
    thread::sleep(Duration::from_millis(150));
    assert!(
        run_cli(&socket_path, &["agent", "rename", "worker", "reviewer"])
            .status
            .success()
    );
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &pane_id,
            "--source",
            "custom:return",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    let waited = waiter.join().unwrap();
    assert!(
        waited.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&waited.stderr)
    );
    let waited: serde_json::Value = serde_json::from_slice(&waited.stdout).unwrap();
    assert_eq!(waited["result"]["agent"]["agent_status"], "idle");
    assert_eq!(waited["result"]["agent"]["name"], "reviewer");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_wait_pins_the_original_terminal_when_name_is_reused() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));

    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let first = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let split = run_cli_json(
        &socket_path,
        &["pane", "split", &first, "--direction", "right"],
    );
    let second = split["result"]["pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &first,
            "--source",
            "custom:race",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    assert!(
        run_cli(&socket_path, &["agent", "rename", &first, "worker"])
            .status
            .success()
    );

    let wait_socket = socket_path.clone();
    let waiter = thread::spawn(move || {
        run_cli(
            &wait_socket,
            &["agent", "wait", "worker", "--timeout", "2000"],
        )
    });
    thread::sleep(Duration::from_millis(250));
    assert!(
        run_cli(&socket_path, &["agent", "rename", "worker", "--clear"])
            .status
            .success()
    );
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &second,
            "--source",
            "custom:race",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    assert!(
        run_cli(&socket_path, &["agent", "rename", &second, "worker"])
            .status
            .success()
    );

    let waited = waiter.join().unwrap();
    assert_eq!(waited.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&waited.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_not_running");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_wait_ignores_other_panes_and_errors_when_its_pane_closes() {
    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let herdr = spawn_herdr(&config_home, &runtime_dir, &socket_path);
    wait_for_socket(&socket_path, Duration::from_secs(5));

    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let first = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    let split = run_cli_json(
        &socket_path,
        &["pane", "split", &first, "--direction", "right"],
    );
    let second = split["result"]["pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &first,
            "--source",
            "custom:close",
            "--agent",
            "pi",
            "--state",
            "working",
        ],
    )
    .status
    .success());
    assert!(
        run_cli(&socket_path, &["agent", "rename", &first, "worker"])
            .status
            .success()
    );

    let wait_socket = socket_path.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = done_tx.send(run_cli(
            &wait_socket,
            &["agent", "wait", "worker", "--timeout", "3000"],
        ));
    });
    thread::sleep(Duration::from_millis(150));
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "report-agent",
            &second,
            "--source",
            "custom:close",
            "--agent",
            "pi",
            "--state",
            "idle",
        ],
    )
    .status
    .success());
    thread::sleep(Duration::from_millis(150));
    assert!(matches!(
        done_rx.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));

    assert!(run_cli(&socket_path, &["pane", "close", &first])
        .status
        .success());
    let waited = done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(waited.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&waited.stderr).unwrap();
    assert_eq!(error["error"]["code"], "agent_not_running");

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn screen_owned_agent_reaches_idle_after_start_and_restart_without_more_output() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let manifests = config_home.join(app_dir_name()).join("agent-detection");
    let bin = base.join("bin");
    fs::create_dir_all(&manifests).unwrap();
    fs::create_dir_all(&bin).unwrap();
    fs::write(
        manifests.join("grok.toml"),
        r#"
id = "grok"
[[rules]]
id = "fixture_idle"
state = "idle"
visible_idle = true
priority = 100
region = "osc_title"
contains = ["fixture:"]
[[rules]]
id = "no_evidence"
state = "unknown"
skip_state_update = true
region = "osc_title"
regex = ['^$']
"#,
    )
    .unwrap();
    let fake_agent = bin.join("grok");
    fs::write(
        &fake_agent,
        "#!/bin/sh\nprintf '\\033]2;fixture:%s\\007' \"$1\"\nIFS= read -r unused\n",
    )
    .unwrap();
    fs::set_permissions(&fake_agent, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"].as_str().unwrap();

    let request = |method: &str, params: serde_json::Value| {
        send_request(
            &socket_path,
            &serde_json::json!({"id": method, "method": method, "params": params}).to_string(),
        )
    };
    let wait_for_idle = |title: &str| {
        let waited = request(
            "agent.wait",
            serde_json::json!({"target": pane_id, "until": ["idle"], "timeout_ms": 6500}),
        );
        let agent = request(
            "agent.get",
            serde_json::json!({"target": pane_id, "metadata_only": true}),
        );
        let explain = request("agent.explain", serde_json::json!({"target": pane_id}));
        assert_eq!(
            agent["result"]["agent"]["agent_status"], "idle",
            "wait: {waited}; agent: {agent}; explain: {explain}"
        );
        assert_eq!(agent["result"]["agent"]["terminal_title"], title);
        assert_eq!(
            explain["result"]["explain"]["matched_rule"]["id"],
            "fixture_idle"
        );
        agent["result"]["agent"]["state_change_seq"]
            .as_u64()
            .unwrap()
    };

    let started = run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "fixture",
            "--kind",
            "grok",
            "--pane",
            pane_id,
            "--timeout",
            "10000",
            "--",
            "first",
        ],
    );
    assert_eq!(started["result"]["type"], "agent_started");
    let first_seq = wait_for_idle("fixture:first");
    assert!(first_seq > 0);

    let restarted = request(
        "agent.restart",
        serde_json::json!({"pane_id": pane_id, "args": ["second"], "timeout_ms": 10000}),
    );
    assert_eq!(restarted["result"]["type"], "agent_started", "{restarted}");
    assert!(wait_for_idle("fixture:second") > first_seq);
    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn agent_restart_uses_saved_launch_argv_and_preserves_agent_metadata() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    let invocations = base.join("pi-invocations");
    let pids = base.join("pi-pids");
    fs::create_dir_all(&bin).unwrap();
    let fake_pi = bin.join("pi");
    fs::write(
        &fake_pi,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {inv}\nprintf '%s\\n' \"$$\" >> {pids}\nexport HERDR_AGENT=pi\n{herdr} pane report-agent \"$HERDR_PANE_ID\" --source custom:restart-pi --agent pi --state idle >/dev/null\nwhile IFS= read -r _prompt; do :; done\n",
            inv = sh_quote(&invocations),
            pids = sh_quote(&pids),
            herdr = sh_quote(Path::new(env!("CARGO_BIN_EXE_herdr"))),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_pi, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();

    let started = run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "pi",
            "--pane",
            &pane_id,
            "--timeout",
            "10000",
            "--",
            "--auto-approve",
            "--model",
            "large",
        ],
    );
    assert_eq!(started["result"]["type"], "agent_started");
    assert_eq!(
        started["result"]["argv"],
        serde_json::json!(["pi", "--auto-approve", "--model", "large"])
    );
    assert_eq!(
        fs::read_to_string(&invocations).unwrap_or_default(),
        "--auto-approve --model large\n"
    );

    let pinned = run_cli_json(&socket_path, &["pane", "pin", &pane_id]);
    assert_eq!(pinned["result"]["pane"]["pinned"], true);
    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    assert_eq!(fetched["result"]["agent"]["pinned"], true);
    let listed = run_cli_json(&socket_path, &["agent", "list"]);
    let listed_agent = listed["result"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["pane_id"] == pane_id)
        .expect("listed agent");
    assert_eq!(listed_agent["pinned"], true);
    for agent in [&fetched["result"]["agent"], listed_agent] {
        assert_eq!(agent["model"], "large");
        assert_eq!(agent["approval_mode"], "auto-approve");
        assert!(agent.get("context_pct").is_none());
    }

    let report = |seq, pct| {
        send_request(
            &socket_path,
            &serde_json::json!({
                "id": "telemetry", "method": "pane.report_metadata",
                "params": {
                    "pane_id": pane_id, "source": "custom:restart-pi", "agent": "pi",
                    "seq": seq, "model": "live-model", "context_pct": pct
                }
            })
            .to_string(),
        )
    };
    assert_eq!(report(2, 100)["result"]["type"], "ok");
    assert_eq!(report(1, 0)["result"]["type"], "ok");
    assert_eq!(report(3, 101)["error"]["code"], "invalid_context_pct");
    let hook_model = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    assert_eq!(
        hook_model["result"]["agent"]["approval_mode"],
        "auto-approve"
    );
    assert_eq!(hook_model["result"]["agent"]["context_pct"], 100);
    assert_eq!(hook_model["result"]["agent"]["model"], "live-model");

    let reported = run_cli(
        &socket_path,
        &[
            "pane",
            "report-metadata",
            &pane_id,
            "--source",
            "custom:restart-pi",
            "--agent",
            "pi",
            "--seq",
            "3",
            "--approval-mode",
            "confirm",
            "--model",
            "live-model",
            "--context-pct",
            "0",
        ],
    );
    assert!(
        reported.status.success(),
        "{}",
        String::from_utf8_lossy(&reported.stderr)
    );
    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    let listed = run_cli_json(&socket_path, &["agent", "list"]);
    let listed_agent = listed["result"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["pane_id"] == pane_id)
        .unwrap();
    for agent in [&fetched["result"]["agent"], listed_agent] {
        assert_eq!(agent["approval_mode"], "confirm");
        assert_eq!(agent["model"], "live-model");
        assert_eq!(agent["context_pct"], 0);
    }

    let restarted = run_cli_json(
        &socket_path,
        &["agent", "restart", &pane_id, "--timeout", "10000"],
    );
    assert_eq!(restarted["result"]["type"], "agent_started");
    assert_eq!(
        restarted["result"]["argv"],
        serde_json::json!(["pi", "--auto-approve", "--model", "large"])
    );
    assert_eq!(restarted["result"]["agent"]["name"], "worker");
    assert_eq!(restarted["result"]["agent"]["pane_id"], pane_id);
    assert_eq!(restarted["result"]["agent"]["pinned"], true);
    assert_eq!(restarted["result"]["agent"]["interactive_ready"], true);
    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    let agent = &fetched["result"]["agent"];
    assert_eq!(agent["model"], "large");
    assert_eq!(agent["approval_mode"], "auto-approve");
    assert!(agent.get("context_pct").is_none());
    wait_until(Duration::from_secs(2), Duration::from_millis(25), || {
        fs::read_to_string(&invocations)
            .unwrap_or_default()
            .lines()
            .count()
            == 2
    });
    assert_eq!(
        fs::read_to_string(&invocations).unwrap_or_default(),
        "--auto-approve --model large\n--auto-approve --model large\n"
    );

    let overridden = run_cli_json(
        &socket_path,
        &[
            "agent",
            "restart",
            &pane_id,
            "--timeout",
            "10000",
            "--",
            "--auto-approve",
            "--model",
            "small",
        ],
    );
    assert_eq!(
        overridden["result"]["argv"],
        serde_json::json!(["pi", "--auto-approve", "--model", "small"])
    );
    wait_until(Duration::from_secs(2), Duration::from_millis(25), || {
        fs::read_to_string(&invocations)
            .unwrap_or_default()
            .lines()
            .count()
            == 3
    });
    assert_eq!(
        fs::read_to_string(&invocations).unwrap_or_default(),
        "--auto-approve --model large\n--auto-approve --model large\n--auto-approve --model small\n"
    );
    let recorded_pids: Vec<_> = fs::read_to_string(&pids)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(recorded_pids.len(), 3);
    assert_eq!(
        recorded_pids
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        3
    );

    let unpinned = run_cli_json(&socket_path, &["pane", "unpin", &pane_id]);
    assert_eq!(unpinned["result"]["pane"]["pinned"], false);
    let fetched = run_cli_json(&socket_path, &["agent", "get", "worker"]);
    assert_eq!(fetched["result"]["agent"]["pinned"], false);

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn screen_detected_vibe_exposes_session_and_visible_blocker() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let fake_vibe = base.join("vibe");
    fs::create_dir_all(&base).unwrap();
    fs::write(
        &fake_vibe,
        "#!/bin/sh\n\
         printf '\\033[2J\\033[HPermission for the bash tool\\r\\n❯ Allow once\\r\\n  Deny\\r\\nEnter select · Esc reject\\r\\n'\n\
         IFS= read -r _\n\
         printf '\\033[2J\\033[HUsage 5%% ctx\\r\\n> \\r\\n'\n\
         IFS= read -r _\n",
    )
    .unwrap();
    fs::set_permissions(&fake_vibe, fs::Permissions::from_mode(0o755)).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, None);
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &["workspace", "create", "--cwd", base.to_str().unwrap()],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"].as_str().unwrap();
    assert!(run_cli(
        &socket_path,
        &[
            "pane",
            "run",
            pane_id,
            &format!(
                "{} --resume=screen-session --auto-approve --model=from-foreground",
                sh_quote(&fake_vibe)
            ),
        ],
    )
    .status
    .success());

    let pane = || run_cli_json(&socket_path, &["pane", "get", pane_id])["result"]["pane"].clone();
    assert!(wait_until(
        Duration::from_secs(8),
        Duration::from_millis(75),
        || pane()["agent_status"] == "blocked",
    ));
    let expected_session = serde_json::json!({
        "source": "mistral-vibe", "agent": "vibe", "kind": "id", "value": "screen-session",
    });
    let expected_blocker = serde_json::json!({
        "kind": "permission_approval",
        "prompt": "Permission for the bash tool",
        "choices": ["Allow once", "Deny"],
    });
    let blocked = pane();
    assert_eq!(blocked["agent_session"], expected_session);
    assert_eq!(blocked["blocked_summary"], expected_blocker);
    assert!(blocked.get("context_pct").is_none());
    let agent = run_cli_json(&socket_path, &["agent", "get", pane_id]);
    assert_eq!(agent["result"]["agent"]["model"], "from-foreground");
    assert_eq!(agent["result"]["agent"]["approval_mode"], "auto-approve");
    assert_eq!(agent["result"]["agent"]["agent_session"], expected_session);
    assert_eq!(
        agent["result"]["agent"]["blocked_summary"],
        expected_blocker
    );
    let event = send_request(
        &socket_path,
        &serde_json::json!({
            "id": "blocked",
            "method": "events.wait",
            "params": {
                "match_event": {
                    "event": "pane_agent_status_changed",
                    "pane_id": pane_id, "agent_status": "blocked"
                },
                "timeout_ms": 1000
            }
        })
        .to_string(),
    );
    assert_eq!(
        event["result"]["event"]["data"]["blocked_summary"],
        expected_blocker
    );

    assert!(
        run_cli(&socket_path, &["pane", "send-keys", pane_id, "Enter"])
            .status
            .success()
    );
    assert!(wait_until(
        Duration::from_secs(5),
        Duration::from_millis(75),
        || matches!(pane()["agent_status"].as_str(), Some("idle" | "done")),
    ));
    let unblocked = pane();
    assert_eq!(unblocked["agent_session"], expected_session);
    assert!(unblocked.get("blocked_summary").is_none());
    assert_eq!(unblocked["context_pct"], 5);
    let agent = run_cli_json(&socket_path, &["agent", "get", pane_id]);
    assert!(agent["result"]["agent"].get("blocked_summary").is_none());
    assert_eq!(agent["result"]["agent"]["context_pct"], 5);

    assert!(
        run_cli(&socket_path, &["pane", "send-keys", pane_id, "Enter"])
            .status
            .success()
    );
    assert!(wait_until(
        Duration::from_secs(5),
        Duration::from_millis(75),
        || {
            let pane = pane();
            pane.get("agent").is_none()
                && pane.get("approval_mode").is_none()
                && pane.get("model").is_none()
                && pane.get("context_pct").is_none()
        },
    ));

    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn restored_vibe_restart_keeps_flags_and_resumes_current_session() {
    assert_restored_agent_restarts(
        "vibe",
        Some(&["vibe", "--yolo"]),
        Some("session-a"),
        Some(RestartSession::Id("mistral-vibe", "session-b")),
        &["--yolo", "--resume", "session-a"],
        &[&["vibe", "--yolo", "--resume", "session-b"]],
    );
}

#[test]
fn restored_vibe_restart_without_saved_launch_drops_stale_resume() {
    assert_restored_agent_restarts(
        "vibe",
        None,
        Some("session-a"),
        Some(RestartSession::Id("mistral-vibe", "session-b")),
        &["--resume", "session-a"],
        &[&["vibe", "--resume", "session-b"]],
    );
}

#[test]
fn restored_vibe_restart_without_session_keeps_flags_but_drops_resume() {
    assert_restored_agent_restarts(
        "vibe",
        Some(&["vibe", "--yolo", "--resume=session-a"]),
        None,
        None,
        &["--yolo", "--resume=session-a"],
        &[&["vibe", "--yolo"]],
    );
}

#[test]
fn restored_vibe_restart_uses_reported_resume_without_session_id() {
    assert_restored_agent_restarts(
        "vibe",
        Some(&["vibe", "--yolo"]),
        None,
        Some(RestartSession::Command(&["vibe", "--resume", "reported"])),
        &["--yolo"],
        &[&["vibe", "--yolo", "--resume", "reported"]],
    );
}

#[test]
fn restored_maki_restart_reuses_reported_resume_without_fresh_report() {
    let expected = &["maki", "--yolo", "--resume", "reported"];
    assert_restored_agent_restarts(
        "maki",
        Some(&["maki", "--yolo"]),
        None,
        Some(RestartSession::Command(&["maki", "--resume", "reported"])),
        &["--yolo"],
        &[expected, expected],
    );
}

#[test]
fn restored_vibe_restart_keeps_flags_when_report_names_another_program() {
    assert_restored_agent_restarts(
        "vibe",
        Some(&["vibe", "--yolo"]),
        None,
        Some(RestartSession::Command(&[
            "other-vibe",
            "--resume",
            "reported",
        ])),
        &["--yolo"],
        &[&["vibe", "--yolo"]],
    );
}

#[test]
fn restored_omp_restart_replaces_stale_short_and_long_selectors() {
    let saved = &[
        "omp",
        "-r",
        "old",
        "--yolo",
        "--resume=older",
        "--",
        "-r",
        "literal",
    ];
    assert_restored_agent_restarts(
        "omp",
        Some(saved),
        None,
        Some(RestartSession::Id("herdr:omp", "current")),
        &saved[1..],
        &[&["omp", "--yolo", "--resume=current", "--", "-r", "literal"]],
    );
}

#[test]
fn restored_maki_restart_inserts_reported_resume_before_separator() {
    let saved = &["maki", "--model", "large", "--", "current", "two words"];
    assert_restored_agent_restarts(
        "maki",
        Some(saved),
        None,
        Some(RestartSession::Command(&["maki", "--resume", "current"])),
        &saved[1..],
        &[&[
            "maki",
            "--model",
            "large",
            "--resume",
            "current",
            "--",
            "current",
            "two words",
        ]],
    );
}

#[test]
fn restored_maki_restart_replaces_stale_reported_selector() {
    let saved = &[
        "maki",
        "--resume=old",
        "--yolo",
        "--",
        "--resume",
        "literal",
    ];
    assert_restored_agent_restarts(
        "maki",
        Some(saved),
        None,
        Some(RestartSession::Command(&["maki", "--resume", "current"])),
        &saved[1..],
        &[&[
            "maki", "--yolo", "--resume", "current", "--", "--resume", "literal",
        ]],
    );
}

enum RestartSession<'a> {
    Id(&'a str, &'a str),
    Command(&'a [&'a str]),
}

fn assert_restored_agent_restarts(
    agent: &str,
    saved_argv: Option<&[&str]>,
    saved_vibe_session: Option<&str>,
    current_session: Option<RestartSession<'_>>,
    cold_args: &[&str],
    restarts: &[&[&str]],
) {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let data_dir = config_home.join(app_dir_name());
    let bin = base.join("bin");
    let invocations = base.join("invocations");
    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&bin).unwrap();

    let source = match current_session.as_ref() {
        Some(RestartSession::Command(_)) => "custom:reported-restart",
        Some(RestartSession::Id(source, _)) => *source,
        None => "mistral-vibe",
    };
    let fake_agent = bin.join(agent);
    fs::write(
        &fake_agent,
        format!(
            "#!/bin/sh\nexport HERDR_AGENT={agent}\n\
             {herdr} pane report-agent \"$HERDR_PANE_ID\" --source {source} --agent {agent} --state idle >/dev/null\n\
             {{ printf '%s\\n' \"$#\"; for arg do printf '%s\\n' \"$arg\"; done; }} >> {inv}\n\
             while IFS= read -r _input; do :; done\n",
            inv = sh_quote(&invocations),
            herdr = sh_quote(Path::new(env!("CARGO_BIN_EXE_herdr"))),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_agent, fs::Permissions::from_mode(0o755)).unwrap();

    let mut snapshot: serde_json::Value = serde_json::from_str(include_str!(
        "../fixtures/session/current-herdr-session.json"
    ))
    .unwrap();
    let workspaces = snapshot["workspaces"].as_array_mut().unwrap();
    workspaces.truncate(1);
    let workspace = &mut workspaces[0];
    workspace["identity_cwd"] = serde_json::json!(base);
    let tabs = workspace["tabs"].as_array_mut().unwrap();
    tabs.truncate(1);
    let pane = &mut tabs[0]["panes"]["1"];
    pane["cwd"] = serde_json::json!(base);
    if let Some(argv) = saved_argv {
        pane["launch_argv"] = serde_json::json!(argv);
    }
    if let Some(session) = saved_vibe_session {
        pane["agent_session"] = serde_json::json!({
            "source": "mistral-vibe", "agent": "vibe", "kind": "id", "value": session,
        });
    }
    fs::write(data_dir.join("session.json"), snapshot.to_string()).unwrap();

    let herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let workspace = run_cli_json(&socket_path, &["workspace", "list"]);
    let workspace_id = workspace["result"]["workspaces"][0]["workspace_id"]
        .as_str()
        .unwrap();
    let panes = run_cli_json(&socket_path, &["pane", "list", "--workspace", workspace_id]);
    let pane_id = panes["result"]["panes"][0]["pane_id"].as_str().unwrap();
    let mut expected = String::new();
    let mut assert_invocation = |args: &[&str]| {
        expected.push_str(&format!("{}\n", args.len()));
        for arg in args {
            expected.push_str(arg);
            expected.push('\n');
        }
        assert!(
            wait_until(Duration::from_secs(8), Duration::from_millis(25), || {
                fs::read_to_string(&invocations).is_ok_and(|text| text == expected)
            }),
            "expected {expected:?}, got {:?}",
            fs::read_to_string(&invocations),
        );
    };
    assert_invocation(cold_args);
    if let Some(session) = current_session {
        assert!(wait_until(
            Duration::from_secs(5),
            Duration::from_millis(25),
            || {
                run_cli(&socket_path, &["agent", "get", pane_id])
                    .status
                    .success()
            }
        ));
        let mut params = serde_json::json!({
            "pane_id": pane_id, "source": source, "agent": agent, "state": "idle", "seq": 1,
        });
        let method = match session {
            RestartSession::Id("herdr:omp", id) => {
                params["agent_session_id"] = serde_json::json!(id);
                params["session_start_source"] = serde_json::json!("resume");
                "pane.report_agent_session"
            }
            RestartSession::Id(_, id) => {
                params["agent_session_id"] = serde_json::json!(id);
                "pane.report_agent"
            }
            RestartSession::Command(argv) => {
                params["resume_argv"] = serde_json::json!(argv);
                "pane.report_agent"
            }
        };
        let response = send_request(
            &socket_path,
            &serde_json::json!({"id": "session", "method": method, "params": params}).to_string(),
        );
        assert_eq!(response["result"]["type"], "ok", "{response}");
        let agent = run_cli_json(&socket_path, &["agent", "get", pane_id]);
        assert_eq!(
            agent["result"]["agent"]["agent_session"]["value"],
            params["agent_session_id"],
        );
    }
    for restart_argv in restarts {
        let restarted = run_cli_json(
            &socket_path,
            &["agent", "restart", pane_id, "--timeout", "8000"],
        );
        assert_invocation(&restart_argv[1..]);
        let argv = restarted["result"]["argv"].as_array().unwrap();
        assert!(
            argv[0] == restart_argv[0]
                || (saved_argv.is_none() && argv[0].as_str() == fake_agent.to_str()),
            "{argv:?}",
        );
        assert_eq!(
            argv[1..],
            serde_json::json!(restart_argv[1..]).as_array().unwrap()[..]
        );
    }
    cleanup_spawned_herdr(herdr, base);
}

#[test]
fn vibe_launch_flags_survive_server_restart_with_native_resume() {
    use std::os::unix::fs::PermissionsExt;

    let base = unique_test_dir();
    let config_home = base.join("config");
    let runtime_dir = base.join("runtime");
    let socket_path = runtime_dir.join("herdr.sock");
    let bin = base.join("bin");
    let invocations = base.join("vibe-invocations");
    fs::create_dir_all(&bin).unwrap();
    let fake_vibe = bin.join("vibe");
    fs::write(
        &fake_vibe,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {inv}\nexport HERDR_AGENT=vibe\n{herdr} pane report-agent \"$HERDR_PANE_ID\" --source mistral-vibe --agent vibe --state idle >/dev/null\n{herdr} pane report-agent-session \"$HERDR_PANE_ID\" --source mistral-vibe --agent vibe --seq 2 --agent-session-id session-0 --session-start-source startup >/dev/null\nwhile IFS= read -r _prompt; do :; done\n",
            inv = sh_quote(&invocations),
            herdr = sh_quote(Path::new(env!("CARGO_BIN_EXE_herdr"))),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_vibe, fs::Permissions::from_mode(0o755)).unwrap();

    let mut herdr = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    let created = run_cli_json(
        &socket_path,
        &[
            "workspace",
            "create",
            "--cwd",
            base.to_str().unwrap(),
            "--label",
            "vibe-restart",
        ],
    );
    let pane_id = created["result"]["root_pane"]["pane_id"]
        .as_str()
        .unwrap()
        .to_string();
    run_cli_json(
        &socket_path,
        &[
            "agent",
            "start",
            "worker",
            "--kind",
            "vibe",
            "--pane",
            &pane_id,
            "--timeout",
            "8000",
            "--",
            "--auto-approve",
            "--resume=initial-session",
        ],
    );
    assert_eq!(
        fs::read_to_string(&invocations).unwrap_or_default(),
        "--auto-approve --resume=initial-session\n"
    );
    let assert_live_session = || {
        let agent = run_cli_json(&socket_path, &["agent", "get", "worker"]);
        assert_eq!(
            agent["result"]["agent"]["agent_session"],
            serde_json::json!({
                "source": "mistral-vibe", "agent": "vibe", "kind": "id", "value": "session-0",
            })
        );
    };
    assert_live_session();

    assert!(run_cli(&socket_path, &["server", "stop"]).status.success());
    let pid = herdr.child.process_id();
    assert!(herdr.child.wait().unwrap().success());
    unregister_spawned_herdr_pid(pid);
    drop(herdr);

    let restarted = spawn_herdr_with_path(&config_home, &runtime_dir, &socket_path, Some(&bin));
    wait_for_socket(&socket_path, Duration::from_secs(5));
    assert!(
        wait_until(Duration::from_secs(8), Duration::from_millis(50), || {
            fs::read_to_string(&invocations)
                .unwrap_or_default()
                .lines()
                .count()
                >= 2
        }),
        "restored vibe should run with its saved flags: {:?}",
        fs::read_to_string(&invocations)
    );
    let lines: Vec<String> = fs::read_to_string(&invocations)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        lines,
        [
            "--auto-approve --resume=initial-session",
            "--auto-approve --resume session-0"
        ]
    );
    assert_live_session();

    cleanup_spawned_herdr(restarted, base);
}

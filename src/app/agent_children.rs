//! Running-process counts for identified agent panes.

use super::App;

impl App {
    /// Counts running processes in the pane's session besides its shell and the
    /// identified agent process. Reads process tables, so call it for one
    /// target at a time, never across every pane.
    pub(super) fn agent_busy_children(
        &self,
        ws_idx: usize,
        pane_id: crate::layout::PaneId,
    ) -> Option<u32> {
        let pane_state = self.state.workspaces.get(ws_idx)?.pane_state(pane_id)?;
        let terminal = self.state.terminals.get(&pane_state.attached_terminal_id)?;
        let expected = crate::detect::parse_agent_label(terminal.effective_agent_label()?)?;
        let shell_pid = self.lookup_runtime_sender(ws_idx, pane_id)?.child_pid()?;
        let job = crate::detect::foreground_job_for_busy_children(shell_pid)?;
        let (agent, _, agent_pid) = crate::detect::identify_agent_process_in_job(&job)?;
        if agent != expected {
            return None;
        }
        busy_child_count(
            shell_pid,
            agent_pid,
            &crate::platform::session_processes(shell_pid),
            crate::platform::process_is_running,
        )
    }
}

/// Returns `None` when the shell or agent is not in `session_pids` or is no
/// longer running, because the count would describe a different process tree.
fn busy_child_count(
    shell_pid: u32,
    agent_pid: u32,
    session_pids: &[u32],
    is_running: impl Fn(u32) -> bool,
) -> Option<u32> {
    if !session_pids.contains(&shell_pid)
        || !session_pids.contains(&agent_pid)
        || !is_running(shell_pid)
        || !is_running(agent_pid)
    {
        return None;
    }
    let count = session_pids
        .iter()
        .filter(|pid| **pid != shell_pid && **pid != agent_pid && is_running(**pid))
        .count();
    u32::try_from(count).ok()
}

#[cfg(test)]
mod tests {
    use super::busy_child_count;

    #[test]
    fn counts_running_session_processes_besides_shell_and_agent() {
        let running = |pid: u32| pid != 31;
        assert_eq!(
            busy_child_count(10, 20, &[10, 20, 30, 31, 32], running),
            Some(2)
        );
        assert_eq!(busy_child_count(10, 20, &[10, 20], running), Some(0));
    }

    #[test]
    fn unknown_when_shell_or_agent_is_missing_or_not_running() {
        let running = |pid: u32| pid != 20;
        assert_eq!(busy_child_count(10, 20, &[10, 20, 30], running), None);
        assert_eq!(busy_child_count(10, 20, &[10, 30], |_| true), None);
        assert_eq!(busy_child_count(10, 20, &[20, 30], |_| true), None);
        assert_eq!(
            busy_child_count(10, 20, &[10, 20, 30], |pid| pid != 10),
            None
        );
    }
}

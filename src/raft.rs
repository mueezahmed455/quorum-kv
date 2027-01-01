use std::collections::BTreeMap;

pub const NODE_COUNT: usize = 3;
pub const QUORUM: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: u64,
    pub command: String,
}

#[derive(Debug, Clone)]
pub struct RaftNode {
    pub id: usize,
    pub current_term: u64,
    pub voted_for: Option<usize>,
    pub role: Role,
    pub log: Vec<LogEntry>, // 1-based logical indexing: log index `i` is `log[i - 1]`
    pub commit_index: usize,
    next_index: [usize; NODE_COUNT],
    match_index: [usize; NODE_COUNT],
    election_deadline: u64,
}

impl RaftNode {
    fn new(id: usize, election_deadline: u64) -> Self {
        Self {
            id,
            current_term: 0,
            voted_for: None,
            role: Role::Follower,
            log: Vec::new(),
            commit_index: 0,
            next_index: [1; NODE_COUNT],
            match_index: [0; NODE_COUNT],
            election_deadline,
        }
    }

    pub fn last_log_index(&self) -> usize {
        self.log.len()
    }

    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(0, |e| e.term)
    }

    fn entry_term(&self, index: usize) -> u64 {
        if index == 0 {
            0
        } else {
            self.log.get(index - 1).map_or(0, |e| e.term)
        }
    }

    fn step_down(&mut self, term: u64) {
        self.current_term = term;
        self.role = Role::Follower;
        self.voted_for = None;
    }
}

#[derive(Debug, Clone)]
struct Lcg {
    state: u64,
}

impl Lcg {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.state
    }

    fn next_range(&mut self, lo: u64, hi_exclusive: u64) -> u64 {
        lo + (self.next_u64() % (hi_exclusive - lo))
    }
}

#[derive(Debug, Clone)]
struct CommittedRecord {
    index: usize,
    entry: LogEntry,
    committed_term: u64,
}

/// Deterministic 3-node Raft quorum simulator with partition injection and
/// explicit safety invariant verification.
pub struct RaftCluster {
    nodes: [RaftNode; NODE_COUNT],
    isolated: [bool; NODE_COUNT],
    rng: Lcg,
    tick: u64,
    leader_history: BTreeMap<u64, usize>,
    committed_history: BTreeMap<usize, CommittedRecord>,
    invariant_error: Option<String>,
}

impl RaftCluster {
    pub fn new(seed: u64) -> Self {
        let mut rng = Lcg::new(seed);
        let nodes = [
            RaftNode::new(0, rng.next_range(3, 9)),
            RaftNode::new(1, rng.next_range(3, 9)),
            RaftNode::new(2, rng.next_range(3, 9)),
        ];
        Self {
            nodes,
            isolated: [false; NODE_COUNT],
            rng,
            tick: 0,
            leader_history: BTreeMap::new(),
            committed_history: BTreeMap::new(),
            invariant_error: None,
        }
    }

    pub fn nodes(&self) -> &[RaftNode; NODE_COUNT] {
        &self.nodes
    }

    pub fn tick_count(&self) -> u64 {
        self.tick
    }

    pub fn leader_history(&self) -> &BTreeMap<u64, usize> {
        &self.leader_history
    }

    pub fn committed_count(&self) -> usize {
        self.committed_history.len()
    }

    /// Isolates `node` from the remaining two nodes (forming a 1 vs 2 partition).
    pub fn isolate(&mut self, node: usize) {
        assert!(node < NODE_COUNT, "invalid node id {node}");
        self.isolated[node] = true;
    }

    pub fn heal(&mut self) {
        self.isolated = [false; NODE_COUNT];
    }

    pub fn is_isolated(&self, node: usize) -> bool {
        self.isolated[node]
    }

    /// Returns the active leader with the highest term, if one exists.
    pub fn leader(&self) -> Option<usize> {
        self.nodes
            .iter()
            .filter(|n| n.role == Role::Leader)
            .max_by_key(|n| n.current_term)
            .map(|n| n.id)
    }

    /// Advances the simulator by one deterministic tick: triggers election timeouts
    /// and replicates/heartbeats from active leaders.
    pub fn tick(&mut self) {
        self.tick += 1;

        for id in 0..NODE_COUNT {
            if self.nodes[id].role == Role::Leader {
                self.replicate_from(id);
            }
        }

        for id in 0..NODE_COUNT {
            if self.nodes[id].role != Role::Leader && self.tick >= self.nodes[id].election_deadline {
                self.start_election(id);
            }
        }
    }

    pub fn run_ticks(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.tick();
        }
    }

    pub fn wait_for_leader(&mut self, max_ticks: usize) -> Option<usize> {
        for _ in 0..max_ticks {
            if let Some(id) = self.leader()
                && !self.isolated[id]
            {
                return Some(id);
            }
            self.tick();
        }
        None
    }

    /// Appends a command to the highest-term active leader and attempts replication
    /// to a majority quorum. Returns `Ok(log_index)` only once committed.
    pub fn propose(&mut self, command: impl Into<String>) -> Result<usize, String> {
        let Some(leader_id) = self.leader() else {
            return Err("no leader elected".to_string());
        };
        let term = self.nodes[leader_id].current_term;
        self.nodes[leader_id].log.push(LogEntry {
            term,
            command: command.into(),
        });
        let index = self.nodes[leader_id].log.len();
        self.nodes[leader_id].match_index[leader_id] = index;
        self.nodes[leader_id].next_index[leader_id] = index + 1;

        self.replicate_from(leader_id);
        if self.nodes[leader_id].commit_index >= index {
            Ok(index)
        } else {
            Err(format!(
                "quorum not reached for entry {index} on leader {leader_id} (term {term})"
            ))
        }
    }

    /// Verifies:
    /// 1. No two leaders in the same term.
    /// 2. Committed entries are present on every elected future leader.
    /// 3. Linearizable consistency across majority (every committed entry resides on
    ///    >= 2/3 nodes and all nodes agree on committed prefixes).
    pub fn check_invariants(&self) -> Result<(), String> {
        if let Some(err) = &self.invariant_error {
            return Err(err.clone());
        }

        // 1. No two active leaders in the same term.
        let mut active_by_term: BTreeMap<u64, usize> = BTreeMap::new();
        for node in &self.nodes {
            if node.role == Role::Leader {
                if let Some(&prev) = active_by_term.get(&node.current_term) {
                    return Err(format!(
                        "two leaders ({prev} and {}) in term {}",
                        node.id, node.current_term
                    ));
                }
                active_by_term.insert(node.current_term, node.id);
                if let Some(&hist) = self.leader_history.get(&node.current_term)
                    && hist != node.id
                {
                    return Err(format!(
                        "leader history mismatch in term {}: recorded {hist}, active {}",
                        node.current_term, node.id
                    ));
                }
            }
        }

        // 2. Leader completeness for active leaders strictly newer than a commit's term.
        for rec in self.committed_history.values() {
            for node in &self.nodes {
                if node.role == Role::Leader && node.current_term > rec.committed_term {
                    match node.log.get(rec.index - 1) {
                        Some(actual) if actual == &rec.entry => {}
                        other => {
                            return Err(format!(
                                "leader {} (term {}) missing committed entry {} ({:?}): found {:?}",
                                node.id, node.current_term, rec.index, rec.entry, other
                            ));
                        }
                    }
                }
            }

            // 3a. Majority quorum holds every committed entry.
            let replicas = self
                .nodes
                .iter()
                .filter(|n| n.log.get(rec.index - 1) == Some(&rec.entry))
                .count();
            if replicas < QUORUM {
                return Err(format!(
                    "committed entry {} replicated on only {replicas}/{NODE_COUNT} nodes",
                    rec.index
                ));
            }
        }

        // 3b. State machine safety: nodes agree on every index up to min commit_index.
        for a in 0..NODE_COUNT {
            for b in (a + 1)..NODE_COUNT {
                let shared = self.nodes[a].commit_index.min(self.nodes[b].commit_index);
                for idx in 1..=shared {
                    if self.nodes[a].log[idx - 1] != self.nodes[b].log[idx - 1] {
                        return Err(format!(
                            "log divergence on committed index {idx} between nodes {a} and {b}"
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    fn can_communicate(&self, a: usize, b: usize) -> bool {
        a == b || (!self.isolated[a] && !self.isolated[b])
    }

    fn reset_deadline(&mut self, id: usize) {
        let timeout = self.rng.next_range(4, 10);
        self.nodes[id].election_deadline = self.tick + timeout;
    }

    fn start_election(&mut self, cand_id: usize) {
        let term = self.nodes[cand_id].current_term + 1;
        self.nodes[cand_id].current_term = term;
        self.nodes[cand_id].role = Role::Candidate;
        self.nodes[cand_id].voted_for = Some(cand_id);
        self.reset_deadline(cand_id);

        let cand_last_term = self.nodes[cand_id].last_log_term();
        let cand_last_idx = self.nodes[cand_id].last_log_index();
        let mut votes = 1usize;

        for peer_id in 0..NODE_COUNT {
            if peer_id == cand_id || !self.can_communicate(cand_id, peer_id) {
                continue;
            }
            let peer_term = self.nodes[peer_id].current_term;
            if peer_term > term {
                self.nodes[cand_id].step_down(peer_term);
                return;
            }
            if peer_term < term {
                self.nodes[peer_id].step_down(term);
            }

            let can_vote = self.nodes[peer_id].voted_for.is_none()
                || self.nodes[peer_id].voted_for == Some(cand_id);
            let peer_last = (
                self.nodes[peer_id].last_log_term(),
                self.nodes[peer_id].last_log_index(),
            );
            let up_to_date = (cand_last_term, cand_last_idx) >= peer_last;

            if can_vote && up_to_date {
                self.nodes[peer_id].voted_for = Some(cand_id);
                self.reset_deadline(peer_id);
                votes += 1;
            }
        }

        if votes >= QUORUM {
            self.become_leader(cand_id, term);
        }
    }

    fn become_leader(&mut self, leader_id: usize, term: u64) {
        if let Some(&prev) = self.leader_history.get(&term)
            && prev != leader_id
        {
            self.invariant_error = Some(format!(
                "election safety violation: nodes {prev} and {leader_id} both elected in term {term}"
            ));
        }
        self.leader_history.insert(term, leader_id);

        for rec in self.committed_history.values() {
            if self.nodes[leader_id].log.get(rec.index - 1) != Some(&rec.entry) {
                self.invariant_error = Some(format!(
                    "leader completeness violation: node {leader_id} elected in term {term} missing committed entry {}",
                    rec.index
                ));
            }
        }

        let last_idx = self.nodes[leader_id].last_log_index();
        self.nodes[leader_id].role = Role::Leader;
        self.nodes[leader_id].next_index = [last_idx + 1; NODE_COUNT];
        self.nodes[leader_id].match_index = [0; NODE_COUNT];
        self.nodes[leader_id].match_index[leader_id] = last_idx;
        self.replicate_from(leader_id);
    }

    fn replicate_from(&mut self, leader_id: usize) {
        if self.nodes[leader_id].role != Role::Leader {
            return;
        }
        let term = self.nodes[leader_id].current_term;

        for peer_id in 0..NODE_COUNT {
            if peer_id == leader_id || !self.can_communicate(leader_id, peer_id) {
                continue;
            }
            if self.nodes[peer_id].current_term > term {
                let higher = self.nodes[peer_id].current_term;
                self.nodes[leader_id].step_down(higher);
                return;
            }

            if self.nodes[peer_id].current_term < term {
                self.nodes[peer_id].step_down(term);
            } else if self.nodes[peer_id].role == Role::Candidate {
                self.nodes[peer_id].role = Role::Follower;
            }
            self.reset_deadline(peer_id);

            // Walk next_index back until prev_index/prev_term match (deterministic RPC retry).
            let mut next_idx = self.nodes[leader_id].next_index[peer_id].max(1);
            loop {
                let prev_idx = next_idx - 1;
                let prev_term = self.nodes[leader_id].entry_term(prev_idx);
                let matches = prev_idx == 0
                    || (self.nodes[peer_id].log.len() >= prev_idx
                        && self.nodes[peer_id].entry_term(prev_idx) == prev_term);
                if matches {
                    let suffix = self.nodes[leader_id].log[prev_idx..].to_vec();
                    self.nodes[peer_id].log.truncate(prev_idx);
                    self.nodes[peer_id].log.extend(suffix);
                    let match_idx = self.nodes[peer_id].log.len();
                    self.nodes[leader_id].match_index[peer_id] = match_idx;
                    self.nodes[leader_id].next_index[peer_id] = match_idx + 1;

                    let leader_commit = self.nodes[leader_id].commit_index;
                    let new_commit = leader_commit.min(match_idx);
                    if new_commit > self.nodes[peer_id].commit_index {
                        self.nodes[peer_id].commit_index = new_commit;
                    }
                    break;
                }
                next_idx -= 1;
            }
        }

        // Raft §5.4.2: only commit entries from the leader's current term by quorum count.
        let last_idx = self.nodes[leader_id].last_log_index();
        let old_commit = self.nodes[leader_id].commit_index;
        for idx in ((old_commit + 1)..=last_idx).rev() {
            if self.nodes[leader_id].entry_term(idx) != term {
                continue;
            }
            let replicated = self.nodes[leader_id]
                .match_index
                .iter()
                .filter(|&&m| m >= idx)
                .count();
            if replicated >= QUORUM {
                self.nodes[leader_id].commit_index = idx;
                for c in (old_commit + 1)..=idx {
                    let entry = self.nodes[leader_id].log[c - 1].clone();
                    self.committed_history
                        .entry(c)
                        .or_insert(CommittedRecord {
                            index: c,
                            entry,
                            committed_term: term,
                        });
                }
                // Propagate updated commit_index to reachable followers right away.
                for peer_id in 0..NODE_COUNT {
                    if peer_id != leader_id && self.can_communicate(leader_id, peer_id) {
                        let m = self.nodes[leader_id].match_index[peer_id];
                        let target = idx.min(m);
                        if target > self.nodes[peer_id].commit_index {
                            self.nodes[peer_id].commit_index = target;
                        }
                    }
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raft_partition_heal_and_rollback_safety() {
        let mut c = RaftCluster::new(42);
        let l1 = c.wait_for_leader(30).expect("initial leader");
        assert_eq!(c.propose("set a=1").unwrap(), 1);
        assert_eq!(c.propose("set b=2").unwrap(), 2);
        c.check_invariants().unwrap();

        // Isolate the current leader; writes to it must NOT commit.
        c.isolate(l1);
        let isolated_res = c.propose("set stale=999");
        assert!(isolated_res.is_err());
        c.check_invariants().unwrap();

        // Majority side must elect a new leader in a higher term and commit.
        let l1_term = c.nodes()[l1].current_term;
        let l2 = (0..30)
            .find_map(|_| {
                c.tick();
                let id = c.leader()?;
                (id != l1 && c.nodes()[id].current_term > l1_term).then_some(id)
            })
            .expect("new leader on majority partition");
        assert_ne!(l2, l1);
        assert_eq!(c.propose("set c=3").unwrap(), 3);
        c.check_invariants().unwrap();

        // Heal partition: old leader steps down, discards uncommitted entry, converges.
        c.heal();
        c.run_ticks(15);
        c.check_invariants().unwrap();

        let ref_log = c.nodes()[l2].log.clone();
        assert_eq!(ref_log.len(), 3);
        assert_eq!(ref_log[2].command, "set c=3");
        for node in c.nodes() {
            assert_eq!(node.log, ref_log, "node {} failed to converge", node.id);
            assert_eq!(node.commit_index, 3);
        }
    }

    #[test]
    fn raft_safety_invariants_across_multiple_seeds() {
        for seed in [1u64, 7, 13, 99, 2025, 314_159, 0xDEAD_BEEF] {
            let mut c = RaftCluster::new(seed);
            let mut step = 0u64;
            for round in 0..5 {
                c.wait_for_leader(40).expect("leader");
                let _ = c.propose(format!("seed{seed}-r{round}-a"));
                c.check_invariants().unwrap();

                let victim = (round + (seed as usize)) % NODE_COUNT;
                c.isolate(victim);
                for _ in 0..12 {
                    c.tick();
                    if step.is_multiple_of(4) {
                        let _ = c.propose(format!("seed{seed}-r{round}-p{step}"));
                    }
                    c.check_invariants().unwrap();
                    step += 1;
                }

                c.heal();
                c.run_ticks(15);
                c.check_invariants().unwrap();
            }

            // After healing and settling, all nodes converge on the committed log.
            let max_commit = c.nodes().iter().map(|n| n.commit_index).max().unwrap();
            assert!(max_commit > 0, "seed {seed} made no progress");
            let leader = c.leader().expect("final leader after heal");
            c.run_ticks(10);
            for node in c.nodes() {
                assert_eq!(
                    node.log[..max_commit],
                    c.nodes()[leader].log[..max_commit],
                    "seed {seed}: node {} diverged after heal",
                    node.id
                );
            }
            c.check_invariants().unwrap();
        }
    }
}

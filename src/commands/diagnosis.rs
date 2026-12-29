//! Names what is wrong with a cluster, and on which node, from what every
//! node's `/metrics` says (`governor::vitals`).
//!
//! `status` and `doctor` share it, so they cannot disagree. A node is asked
//! twice: by this command, and by every other member. That tells a node that is
//! down from a link that is cut, from whichever node the command runs on.

use std::collections::BTreeMap;
use std::fmt;

use super::common::{metric_to_u64, parse_node_label, parse_prometheus_metric_line};
use super::render::format_size;
use crate::observability::metrics::{
    DISK_AVAILABLE_GAUGE, DISK_SIZE_GAUGE, DISK_TAKES_WRITES_GAUGE, PEER_ANSWERS_GAUGE,
    PG_ANSWERS_GAUGE,
};

/// Below four WAL segments of room, `PostgreSQL` is about to stop.
const DISK_FULL: u64 = 64 << 20;

/// Under a twentieth of the disk is time to act.
const DISK_LOW_DIVISOR: u64 = 20;

/// The part of a node that is at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Part {
    Pgbattery,
    Postgres,
    Disk,
    Network,
    Replication,
}

/// One thing that is wrong.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Fault {
    pub part: Part,
    /// The node at fault, or the two at the ends of a link.
    pub nodes: Vec<Name>,
    /// What to tell the operator.
    pub message: String,
}

/// What a node is called: its id, or its address while nobody knows that.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub enum Name {
    Id(u64),
    Addr(String),
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => write!(f, "node {id}"),
            Self::Addr(addr) => write!(f, "node {addr}"),
        }
    }
}

/// How a node took this command's request.
#[derive(Debug, Clone)]
pub(super) enum Reply {
    Told(Facts),
    /// It took the connection and said nothing.
    Silent,
    /// No connection.
    Unreached,
}

impl Reply {
    /// What a failed request says. The client's connect timeout is the shorter
    /// one, so a request that ran out of time later had a connection.
    pub(super) fn from_error(error: &reqwest::Error) -> Self {
        if error.is_connect() {
            Self::Unreached
        } else {
            Self::Silent
        }
    }
}

/// One member, as this command found it.
#[derive(Debug, Clone)]
pub(super) struct Seen {
    pub id: Option<u64>,
    pub addr: String,
    pub reply: Reply,
}

impl Seen {
    const fn facts(&self) -> Option<&Facts> {
        match &self.reply {
            Reply::Told(facts) => Some(facts),
            Reply::Silent | Reply::Unreached => None,
        }
    }

    fn id(&self) -> Option<u64> {
        self.facts().and_then(|facts| facts.id).or(self.id)
    }

    fn name(&self) -> Name {
        self.id()
            .map_or_else(|| Name::Addr(self.addr.clone()), Name::Id)
    }
}

/// What one node's `/metrics` says of itself and of the members it asks.
/// `None`, or no entry, where it says nothing.
#[derive(Debug, Clone, Default)]
pub(super) struct Facts {
    id: Option<u64>,
    /// Its Raft runs. Its metrics are served before that.
    started: bool,
    leads: bool,
    learner: bool,
    pg_answers: Option<bool>,
    takes_writes: Option<bool>,
    disks: BTreeMap<String, Disk>,
    peers: BTreeMap<u64, bool>,
    /// A leader's standbys: whether each streams, and whether it keeps up.
    standbys: BTreeMap<u64, Stream>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Disk {
    available: u64,
    size: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Stream {
    health: f64,
    lag: u64,
}

impl Facts {
    pub(super) fn read(body: &str) -> Self {
        let mut facts = Self::default();
        for metric in body.lines().filter_map(parse_prometheus_metric_line) {
            let (value, yes) = (metric.value, metric.value > 0.5);
            let node = || parse_node_label(metric.metric_part);
            match metric.name {
                "pgbattery_node_id" => facts.id = Some(metric_to_u64(value)),
                "pgbattery_raft_is_leader" => {
                    facts.started = true;
                    facts.leads = yes;
                }
                "pgbattery_raft_is_learner" => facts.learner = yes,
                PG_ANSWERS_GAUGE => facts.pg_answers = Some(yes),
                DISK_TAKES_WRITES_GAUGE => facts.takes_writes = Some(yes),
                DISK_AVAILABLE_GAUGE => {
                    if let Some(disk) = facts.disk(metric.metric_part) {
                        disk.available = metric_to_u64(value);
                    }
                }
                DISK_SIZE_GAUGE => {
                    if let Some(disk) = facts.disk(metric.metric_part) {
                        disk.size = metric_to_u64(value);
                    }
                }
                PEER_ANSWERS_GAUGE => facts.peers.extend(node().map(|id| (id, yes))),
                "pgbattery_replica_health" => {
                    if let Some(id) = node() {
                        facts.standbys.entry(id).or_default().health = value;
                    }
                }
                "pgbattery_replica_lag_bytes" => {
                    if let Some(id) = node() {
                        facts.standbys.entry(id).or_default().lag = metric_to_u64(value);
                    }
                }
                _ => {}
            }
        }
        facts
    }

    fn disk(&mut self, metric_part: &str) -> Option<&mut Disk> {
        let (_, rest) = metric_part.split_once("holds=\"")?;
        let (holds, _) = rest.split_once('"')?;
        Some(self.disks.entry(holds.to_string()).or_default())
    }

    /// Whether this node says anything of its own condition.
    pub(super) const fn speaks_of_itself(&self) -> bool {
        self.pg_answers.is_some()
    }

    /// The fullest of its disks, as (available, size).
    pub(super) fn least_room(&self) -> Option<(u64, u64)> {
        let disks = self.disks.values().filter(|disk| disk.size > 0);
        let least = disks.min_by_key(|disk| disk.available)?;
        Some((least.available, least.size))
    }
}

/// Every fault that shows in what the members say.
pub(super) fn diagnose(seen: &[Seen]) -> Vec<Fault> {
    let links = cut_links(seen);
    let mut faults = Vec::new();
    for node in seen {
        match node.facts() {
            Some(facts) => faults.extend(own_faults(node, facts)),
            None => faults.extend(why_absent(node, seen, &links)),
        }
    }
    let behind = standbys_at_fault(seen, &faults, &links);
    faults.extend(links);
    faults.extend(behind);
    faults
}

/// Whether writes go on whichever node is lost next: a majority of the voters
/// is left without it and without any node at fault. A cut link costs one of
/// its two ends.
pub(super) fn survives_another_loss(seen: &[Seen], faults: &[Fault]) -> bool {
    let voters = seen
        .iter()
        .filter(|node| !node.facts().is_some_and(|facts| facts.learner))
        .count();
    let mut lost: Vec<&Name> = Vec::new();
    let (links, nodes): (Vec<_>, Vec<_>) = faults.iter().partition(|f| f.nodes.len() > 1);
    for name in nodes.iter().flat_map(|fault| &fault.nodes) {
        if !lost.contains(&name) {
            lost.push(name);
        }
    }
    for link in links {
        if !link.nodes.iter().any(|name| lost.contains(&name)) {
            lost.extend(link.nodes.first());
        }
    }
    voters.saturating_sub(lost.len() + 1) > voters / 2
}

/// The members that say `node` answers them.
fn reached_by<'a>(node: &Seen, seen: &'a [Seen]) -> impl Iterator<Item = &'a Seen> {
    let id = node.id();
    seen.iter().filter(move |other| {
        let peers = other.facts().map(|facts| &facts.peers);
        id.is_some_and(|id| peers.and_then(|peers| peers.get(&id)) == Some(&true))
    })
}

/// Pairs of live members of which one does not reach the other.
fn cut_links(seen: &[Seen]) -> Vec<Fault> {
    let lives = |node: &Seen| {
        node.facts().is_some_and(|facts| facts.started) || reached_by(node, seen).next().is_some()
    };
    let misses = |from: &Seen, to: &Seen| {
        let peers = from.facts().map(|facts| &facts.peers);
        to.id()
            .is_some_and(|to| peers.and_then(|peers| peers.get(&to)) == Some(&false))
    };
    let mut cut = Vec::new();
    for (index, one) in seen.iter().enumerate() {
        for other in seen.iter().skip(index + 1) {
            let ways = [(one, other), (other, one)];
            if lives(one) && lives(other) && ways.iter().any(|(from, to)| misses(from, to)) {
                let (one, other) = (one.name(), other.name());
                cut.push(Fault {
                    part: Part::Network,
                    message: format!("{one} and {other} do not reach each other over the network"),
                    nodes: vec![one, other],
                });
            }
        }
    }
    cut
}

fn own_faults(node: &Seen, facts: &Facts) -> Vec<Fault> {
    let name = node.name();
    let fault = |part, message| Fault {
        part,
        nodes: vec![name.clone()],
        message,
    };
    let mut faults = Vec::new();
    if !facts.started {
        let message = format!("pgbattery on {name} is starting and not yet in the cluster");
        faults.push(fault(Part::Pgbattery, message));
    }
    if facts.pg_answers == Some(false) {
        let message = format!("PostgreSQL on {name} is down or does not answer");
        faults.push(fault(Part::Postgres, message));
    }
    if facts.takes_writes == Some(false) {
        let message = format!("A disk on {name} takes no writes");
        faults.push(fault(Part::Disk, message));
    }
    // One disk may hold all three.
    let mut told: Vec<Disk> = Vec::new();
    for disk in facts.disks.values().filter(|disk| disk.size > 0) {
        if told.contains(disk) {
            continue;
        }
        told.push(*disk);
        let full = disk.available < DISK_FULL;
        if full || disk.available < disk.size / DISK_LOW_DIVISOR {
            let holds: Vec<_> = facts
                .disks
                .iter()
                .filter(|(_, other)| *other == disk)
                .map(|(holds, _)| holds.as_str())
                .collect();
            let message = format!(
                "The disk on {name} is {}: {} of {} left ({})",
                if full { "full" } else { "almost full" },
                format_size(disk.available),
                format_size(disk.size),
                holds.join(", "),
            );
            faults.push(fault(Part::Disk, message));
        }
    }
    faults
}

/// Why `node` did not answer this command, unless a cut link says so already.
fn why_absent(node: &Seen, seen: &[Seen], links: &[Fault]) -> Option<Fault> {
    let name = node.name();
    if links.iter().any(|link| link.nodes.contains(&name)) {
        return None;
    }
    let (part, message) = if reached_by(node, seen).next().is_some() {
        (
            Part::Network,
            format!("{name} answers other nodes, but not this command"),
        )
    } else if matches!(node.reply, Reply::Silent) {
        (
            Part::Pgbattery,
            format!("pgbattery on {name} takes connections but does not answer: it is frozen"),
        )
    } else {
        (
            Part::Pgbattery,
            format!("pgbattery on {name} is not running, or its machine is down or cut off"),
        )
    };
    Some(Fault {
        part,
        nodes: vec![name],
        message,
    })
}

/// Standbys that the leader says do not stream, or fall behind, for no reason
/// already named.
fn standbys_at_fault(seen: &[Seen], faults: &[Fault], links: &[Fault]) -> Vec<Fault> {
    let mut leaders = seen.iter().filter(|node| {
        let facts = node.facts();
        facts.is_some_and(|facts| facts.leads && facts.speaks_of_itself())
    });
    let (Some(leader), None) = (leaders.next(), leaders.next()) else {
        return Vec::new();
    };
    let Some(standbys) = leader.facts().map(|facts| &facts.standbys) else {
        return Vec::new();
    };
    let explained = |name: &Name| {
        let mut of_node = faults.iter().filter(|fault| fault.nodes.contains(name));
        of_node.any(|fault| matches!(fault.part, Part::Postgres | Part::Pgbattery))
            || links
                .iter()
                .any(|link| link.nodes.contains(name) && link.nodes.contains(&leader.name()))
    };
    seen.iter()
        .filter(|node| node.facts().is_some_and(|facts| !facts.leads))
        .filter_map(|node| {
            let (id, name) = (node.id()?, node.name());
            let standby = standbys.get(&id).copied().unwrap_or_default();
            if standby.health > 0.75 || explained(&name) {
                return None;
            }
            let message = if standby.health > 0.25 {
                format!(
                    "The standby on {name} is {} behind the leader",
                    format_size(standby.lag)
                )
            } else {
                format!("The standby on {name} does not stream from the leader")
            };
            Some(Fault {
                part: Part::Replication,
                nodes: vec![name],
                message,
            })
        })
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
pub(super) mod tests {
    use super::*;

    /// One node of a healthy cluster of `nodes`, led by node 1, in the words of
    /// its own `/metrics`.
    pub(in crate::commands) fn healthy_body(id: u64, nodes: u64) -> String {
        let leads = id == 1;
        let mut lines = vec![
            format!("pgbattery_node_id {id}"),
            format!("pgbattery_raft_is_leader {}", u8::from(leads)),
            "pgbattery_raft_term 7".to_string(),
            "pgbattery_pg_answers 1".to_string(),
            "pgbattery_disk_takes_writes 1".to_string(),
        ];
        for holds in ["data", "wal", "raft"] {
            lines.push(format!(
                "pgbattery_disk_available_bytes{{holds=\"{holds}\"}} 60000000000"
            ));
            lines.push(format!(
                "pgbattery_disk_size_bytes{{holds=\"{holds}\"}} 100000000000"
            ));
        }
        for other in (1..=nodes).filter(|other| *other != id) {
            lines.push(format!("pgbattery_peer_answers{{node=\"{other}\"}} 1"));
            if leads {
                lines.push(format!("pgbattery_replica_health{{node=\"{other}\"}} 1"));
                lines.push(format!("pgbattery_replica_is_sync{{node=\"{other}\"}} 2"));
                lines.push(format!("pgbattery_replica_lag_bytes{{node=\"{other}\"}} 0"));
            }
        }
        lines.join("\n")
    }

    /// `body` with the value of `metric` replaced.
    fn with(body: &str, metric: &str, value: &str) -> String {
        assert!(
            body.lines().any(|line| line.starts_with(metric)),
            "{metric}"
        );
        let swapped = body.lines().map(|line| {
            if line.starts_with(metric) {
                format!("{metric} {value}")
            } else {
                line.to_string()
            }
        });
        swapped.collect::<Vec<_>>().join("\n")
    }

    fn told(id: u64, body: &str) -> Seen {
        Seen {
            id: Some(id),
            addr: format!("10.0.0.{id}:9090"),
            reply: Reply::Told(Facts::read(body)),
        }
    }

    fn absent(id: u64, reply: Reply) -> Seen {
        Seen {
            id: Some(id),
            addr: format!("10.0.0.{id}:9090"),
            reply,
        }
    }

    fn cluster(nodes: u64) -> Vec<Seen> {
        (1..=nodes)
            .map(|id| told(id, &healthy_body(id, nodes)))
            .collect()
    }

    /// The leader's words once node 3 has stopped streaming.
    fn leader_without_3() -> String {
        with(
            &healthy_body(1, 3),
            "pgbattery_replica_health{node=\"3\"}",
            "0",
        )
    }

    fn parts(seen: &[Seen]) -> Vec<(Part, Vec<Name>)> {
        let faults = diagnose(seen);
        faults.into_iter().map(|f| (f.part, f.nodes)).collect()
    }

    fn at(id: u64) -> Vec<Name> {
        vec![Name::Id(id)]
    }

    #[test]
    fn a_healthy_cluster_has_no_fault_and_a_node_to_spare() {
        let seen = cluster(3);
        assert_eq!(diagnose(&seen), Vec::new());
        assert!(survives_another_loss(&seen, &[]));
    }

    #[test]
    fn a_server_that_cannot_start_is_named_with_its_node() {
        let mut seen = cluster(3);
        seen[0] = told(1, &leader_without_3());
        seen[2] = told(3, &with(&healthy_body(3, 3), "pgbattery_pg_answers", "0"));
        assert_eq!(parts(&seen), vec![(Part::Postgres, at(3))]);
        assert!(!survives_another_loss(&seen, &diagnose(&seen)));
    }

    #[test]
    fn a_full_disk_is_named_beside_the_server_it_stopped() {
        let mut full = with(&healthy_body(3, 3), "pgbattery_pg_answers", "0");
        for holds in ["data", "wal", "raft"] {
            let metric = format!("pgbattery_disk_available_bytes{{holds=\"{holds}\"}}");
            full = with(&full, &metric, "0");
        }
        let mut seen = cluster(3);
        seen[0] = told(1, &leader_without_3());
        seen[2] = told(3, &full);
        assert_eq!(
            parts(&seen),
            vec![(Part::Postgres, at(3)), (Part::Disk, at(3))],
            "one disk holds all three, so it is named once"
        );
    }

    #[test]
    fn a_disk_that_only_runs_low_is_a_fault_too() {
        let metric = "pgbattery_disk_available_bytes{holds=\"wal\"}";
        let mut seen = cluster(3);
        seen[1] = told(2, &with(&healthy_body(2, 3), metric, "4000000000"));
        let faults = diagnose(&seen);
        assert_eq!(faults.len(), 1, "{faults:?}");
        let message = &faults.first().unwrap().message;
        assert!(message.contains("almost full"), "{message}");
        assert!(message.contains("(wal)"), "{message}");
    }

    /// Seen from node 1, which node 3 no longer answers, and from node 2,
    /// which both do.
    #[test]
    fn a_cut_link_is_named_from_either_side_of_it() {
        let cut = with(
            &leader_without_3(),
            "pgbattery_peer_answers{node=\"3\"}",
            "0",
        );
        let link = vec![(Part::Network, vec![Name::Id(1), Name::Id(3)])];

        let mut from_1 = cluster(3);
        from_1[0] = told(1, &cut);
        from_1[2] = absent(3, Reply::Unreached);
        assert_eq!(parts(&from_1), link);

        let mut from_2 = cluster(3);
        from_2[0] = told(1, &cut);
        from_2[2] = told(
            3,
            &with(
                &healthy_body(3, 3),
                "pgbattery_peer_answers{node=\"1\"}",
                "0",
            ),
        );
        assert_eq!(parts(&from_2), link);
    }

    /// Nobody gets an answer from node 3: whether it took the connection tells
    /// a process that is frozen from one that is gone.
    #[test]
    fn a_frozen_pgbattery_is_told_from_one_that_is_gone() {
        let unanswered = |body: &str| with(body, "pgbattery_peer_answers{node=\"3\"}", "0");
        let mut seen = cluster(3);
        seen[0] = told(1, &unanswered(&leader_without_3()));
        seen[1] = told(2, &unanswered(&healthy_body(2, 3)));
        for (reply, says) in [(Reply::Silent, "frozen"), (Reply::Unreached, "not running")] {
            seen[2] = absent(3, reply);
            let faults = diagnose(&seen);
            assert_eq!(faults.len(), 1, "{faults:?}");
            let fault = faults.first().unwrap();
            assert_eq!((fault.part, &fault.nodes), (Part::Pgbattery, &at(3)));
            assert!(fault.message.contains(says), "{}", fault.message);
        }
    }

    #[test]
    fn a_standby_that_streams_nothing_or_lags_is_named() {
        let mut seen = cluster(3);
        seen[0] = told(1, &leader_without_3());
        assert_eq!(parts(&seen), vec![(Part::Replication, at(3))]);

        let lagging = with(
            &with(
                &healthy_body(1, 3),
                "pgbattery_replica_health{node=\"3\"}",
                "0.5",
            ),
            "pgbattery_replica_lag_bytes{node=\"3\"}",
            "93200000",
        );
        seen[0] = told(1, &lagging);
        let faults = diagnose(&seen);
        assert_eq!(faults.len(), 1, "{faults:?}");
        let message = &faults.first().unwrap().message;
        assert!(message.contains("node 3 is 93.2 MB"), "{message}");
    }

    /// A disk that runs low stops no stream, so it is no reason to leave out
    /// that there is none.
    #[test]
    fn a_low_disk_does_not_hide_a_standby_that_streams_nothing() {
        let metric = "pgbattery_disk_available_bytes{holds=\"wal\"}";
        let mut seen = cluster(3);
        seen[0] = told(1, &leader_without_3());
        seen[2] = told(3, &with(&healthy_body(3, 3), metric, "4000000000"));
        assert_eq!(
            parts(&seen),
            vec![(Part::Disk, at(3)), (Part::Replication, at(3))]
        );
    }

    /// Five voters keep a majority without the node at fault and one more.
    #[test]
    fn one_fault_leaves_five_nodes_one_to_spare() {
        let mut seen = cluster(5);
        seen[4] = told(5, &with(&healthy_body(5, 5), "pgbattery_pg_answers", "0"));
        let faults = diagnose(&seen);
        assert_eq!(faults.len(), 1, "{faults:?}");
        assert!(survives_another_loss(&seen, &faults));
    }

    /// A lone node has no standby to miss and nothing to spare.
    #[test]
    fn a_lone_node_has_no_fault() {
        let seen = cluster(1);
        assert_eq!(diagnose(&seen), Vec::new());
        assert!(!survives_another_loss(&seen, &[]));
    }

    /// Its metrics are served before its Raft runs, which a long recovery or a
    /// disk that hangs puts off. No member gets an answer from it meanwhile, and
    /// the network is not to blame.
    #[test]
    fn a_node_that_is_still_starting_is_no_cut_link() {
        let unanswered = |body: &str| with(body, "pgbattery_peer_answers{node=\"3\"}", "0");
        let mut seen = cluster(3);
        seen[0] = told(1, &unanswered(&leader_without_3()));
        seen[1] = told(2, &unanswered(&healthy_body(2, 3)));
        seen[2] = told(3, "pgbattery_node_id 3");
        let faults = diagnose(&seen);
        assert_eq!(faults.len(), 1, "{faults:?}");
        let fault = faults.first().unwrap();
        assert_eq!((fault.part, &fault.nodes), (Part::Pgbattery, &at(3)));
        assert!(fault.message.contains("starting"), "{}", fault.message);
        assert!(!survives_another_loss(&seen, &faults));

        // It says what it waits for.
        let waits = "pgbattery_node_id 3\npgbattery_disk_takes_writes 0";
        seen[2] = told(3, waits);
        assert_eq!(
            parts(&seen),
            vec![(Part::Pgbattery, at(3)), (Part::Disk, at(3))]
        );
    }

    /// A node that says nothing of itself is not called sound or broken.
    #[test]
    fn a_node_without_the_gauges_is_no_fault() {
        let body = "pgbattery_node_id 3\npgbattery_raft_is_leader 0";
        assert!(!Facts::read(body).speaks_of_itself());
        assert_eq!(own_faults(&told(3, body), &Facts::read(body)), Vec::new());
    }
}

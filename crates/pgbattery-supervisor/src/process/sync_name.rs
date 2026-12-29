//! The name a sync list counts a standby by.
//!
//! It says on which timeline's history the standby was shown to be. A
//! walreceiver reconnects by itself, under the name it has, to an address whose
//! node may have been replaced and promoted since, and begins by naming its own
//! end. By a name without that, the new primary acknowledged commits that no
//! other node had. Every promotion has a timeline of its own, so its list has no
//! name that was given before.
//!
//! What asks for a list or reads who streams names nodes alone. Only here, at
//! `PostgreSQL`, does a timeline come with it.

use std::fmt::Display;

/// How the name of each member begins, before its node id.
const OF_A_NODE: &str = "pgbattery_node_";

/// The timeline a primary writes on, in SQL. An error in recovery.
pub(crate) const WRITTEN_TIMELINE: &str =
    "('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::bigint";

/// The name of `node` on the history of `timeline`: a number, or SQL's `%s`.
pub(crate) fn of_node(node: u64, timeline: impl Display) -> String {
    format!("{OF_A_NODE}{node}_on_{timeline}")
}

/// The name of a node that has yet to be shown where it stands. No list has it.
pub(crate) fn of_nobody_yet(node: u64) -> String {
    format!("pgbattery_unplaced_{node}")
}

/// On which timeline's history `postgresql.auto.conf` names `node`, if it does.
pub(crate) fn named_on(auto_conf: &str, node: u64) -> Option<u32> {
    let (_, rest) = auto_conf.split_once(&of_node(node, ""))?;
    let digits = rest.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

/// Whether a list names any member.
pub(crate) fn names_members(list: &str) -> bool {
    list.contains(OF_A_NODE)
}

/// A sync list that names members, for a primary on `timeline`. Any other is as
/// it was.
pub(crate) fn list_on(list: &str, timeline: u32) -> String {
    let Some((count, names)) = list.split_once('(').filter(|_| names_members(list)) else {
        return list.to_owned();
    };
    let names = names.trim_end().trim_end_matches(')').split(',');
    let names: Vec<String> = names
        .map(|name| format!("{}_on_{timeline}", name.trim()))
        .collect();
    format!("{count}({})", names.join(", "))
}

/// The member that streams by `name`, if a primary on `timeline` counts it.
pub(crate) fn member_on(name: &str, timeline: u32) -> Option<&str> {
    let member = name.strip_suffix(&format!("_on_{timeline}"))?;
    member.starts_with(OF_A_NODE).then_some(member)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_primary_counts_only_who_was_placed_on_its_timeline() {
        let list = "FIRST 1 (pgbattery_node_2, pgbattery_node_3)";
        let here = "FIRST 1 (pgbattery_node_2_on_5, pgbattery_node_3_on_5)";
        assert_eq!(list_on(list, 5), here);
        let name = of_node(3, 5);
        assert_eq!(name, "pgbattery_node_3_on_5");
        assert_eq!(member_on(&name, 5), Some("pgbattery_node_3"));
        for elsewhere in [
            "pgbattery_node_3_on_4",
            "pgbattery_node_3_on_15",
            "pgbattery_node_3",
            "pgbattery_unplaced_3",
            "somebody_on_5",
        ] {
            assert_eq!(member_on(elsewhere, 5), None);
        }
    }

    #[test]
    fn a_configuration_says_for_which_timeline_it_names_a_node() {
        let conninfo = "'host=10.0.0.1 application_name=pgbattery_node_3_on_15'";
        assert_eq!(named_on(conninfo, 3), Some(15));
        assert_eq!(named_on(conninfo, 1), None);
        assert_eq!(named_on(&of_nobody_yet(3), 3), None);
    }

    #[test]
    fn a_list_of_nobody_is_as_it_was() {
        for list in ["", "FIRST 1 (pgbattery_no_standby)"] {
            assert_eq!(list_on(list, 5), list);
        }
    }
}

//! Who a node that lost its log is allowed to come back as.

use super::*;

fn any_address() -> &'static str {
    if kani::any() {
        "10.0.0.1:1"
    } else {
        "10.0.0.2:1"
    }
}

/// A node with an empty log is demoted before it is let back in, unless the
/// demotion could never commit: only among two voters is it needed for that.
/// The answer comes from a leader, so the joiner is never the only voter.
#[kani::proof]
#[kani::unwind(12)]
fn a_voter_without_its_log_stops_voting_whenever_that_can_commit() {
    let registered = kani::any::<bool>().then(any_address);
    let (address, votes, voters): (_, bool, usize) = (any_address(), kani::any(), kani::any());
    kani::assume(!votes || (registered.is_some() && voters >= 2));
    let commits_without_it = voters / 2 + 1 <= voters - usize::from(votes);
    match Standing::from_record(registered, address, votes, voters) {
        Standing::Newcomer => assert!(registered.is_none()),
        Standing::Elsewhere { .. } => assert!(registered.is_some_and(|at| at != address)),
        Standing::Learner => assert!(registered == Some(address) && !votes),
        Standing::Voter => assert!(registered == Some(address) && votes && commits_without_it),
        Standing::OneOfTwo => assert!(registered == Some(address) && votes && !commits_without_it),
    }
}

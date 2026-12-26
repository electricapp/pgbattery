//! When a leader may promote, and onto which timeline.

use super::*;
use pgbattery_core::proof_support::{any_uptime, epoch};

fn any_claim() -> Option<TimelineClaim> {
    kani::any::<bool>().then(|| TimelineClaim {
        term: kani::any(),
        timeline: kani::any(),
    })
}

/// The hold-down ends exactly one lease after its anchor, reports what has
/// run of it, and an anchor from the future holds.
#[kani::proof]
#[kani::unwind(3)] // The standard library subtracts instants by recursion.
fn a_hold_down_lasts_one_lease() {
    let (anchor, now) = (any_uptime(), any_uptime());
    let lease = crate::governor::DEFAULT_LEASE_DURATION;
    let held = promotion_lease_holddown(Some(epoch() + anchor), epoch() + now, lease);
    let ran = now.checked_sub(anchor).unwrap_or_default();
    assert!(held == (ran < lease).then_some(ran));
}

/// A claim is a new timeline: past every one the cluster claimed and every
/// one this directory has a history file for, which is never fewer than one.
/// Only a claim of this term is promoted onto, and only while the directory
/// can still land on it.
#[kani::proof]
fn a_claim_is_a_new_timeline() {
    let (newest, term) = (any_claim(), kani::any());
    let history = kani::any_where(|timeline: &u32| *timeline >= 1);
    match promotion_step(newest, term, history) {
        PromotionStep::Claim(timeline) => {
            assert!(timeline > 1);
            // Out of numbers, the claim repeats the last and the log refuses it.
            assert!(timeline > history || history == u32::MAX);
            assert!(
                newest.is_none_or(|claim| timeline > claim.timeline)
                    || newest.is_some_and(|claim| claim.timeline == u32::MAX)
            );
        }
        PromotionStep::Promote(timeline) => {
            assert!(newest == Some(TimelineClaim { term, timeline }));
            assert!(history < timeline);
        }
    }
}

/// A primary opens on no timeline but the newest claimed, once any is.
#[kani::proof]
fn a_primary_opens_only_on_the_newest_claim() {
    let terms = TimelineTerms {
        claimed: kani::any(),
        newest: any_claim(),
    };
    let timeline: u32 = kani::any();
    let elsewhere = terms.newest.is_some_and(|claim| claim.timeline != timeline);
    assert!(on_claimed_timeline(terms, timeline) == !(terms.claimed && elsewhere));
}

/// Whatever may be a writable primary is fenced before it is stopped: only a
/// confirmed standby, or no server at all, is spared.
#[kani::proof]
fn whatever_may_be_writable_is_fenced() {
    let (postmaster, in_recovery): (bool, Option<bool>) = (kani::any(), kani::any());
    let spared = !postmaster || in_recovery == Some(true);
    assert!(should_fence_before_demote(postmaster, in_recovery) == !spared);
}

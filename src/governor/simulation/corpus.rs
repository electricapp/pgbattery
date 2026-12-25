//! Every failure a sweep has found, kept and run again on each push, and those
//! written by hand to reach what no sweep does.
//!
//! One file each, in `corpus/`: the schedule it shrank to, and the seed and
//! commit it failed under. After a change to the code only the schedule still
//! means what it did: the same faults, at the same times, under the same
//! timers. The seed draws another run then, and means what it did only on its
//! commit. So the schedule is run under many seeds, which vary no more than
//! its delays, and the seed is run as one more draw.
//!
//! A schedule that no longer comes to its situation breaks nothing either. One
//! that names a planted bug has to catch it still.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::Sabotage;
use super::schedule::Plan;
use super::swarm::Schedule;
use super::sweep::{Verdict, search};

/// How many seeds a kept schedule is run under, besides its own. A race needs
/// them: one of these broke under one in ten.
const DELAYS: u64 = 50;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Kept {
    /// The contract it broke, and what allowed that.
    pub broke: String,
    /// What still allows it. Without this, no run of it may break anything;
    /// with it, one has to, so that it goes when the bug does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<String>,
    /// The bug it has to catch, and the contract that breaks then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planted: Option<(Sabotage, String)>,
    /// Where a sweep found it. One written by hand has neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    pub schedule: Schedule,
}

impl Kept {
    /// Run it again under its own delays and others: a run that breaks
    /// `contract`, or any for "", if one does.
    pub(super) fn again(&self, contract: &str, sabotage: Option<Sabotage>) -> Option<Verdict> {
        let written = || Plan::Written(self.schedule.clone());
        let own = self.seed.into_iter();
        let own = own.flat_map(|seed| [(seed, written()), (seed, Plan::Drawn)]);
        let others = (0..DELAYS).map(|seed| (seed, written()));
        let runs: Vec<(u64, Plan)> = own.chain(others).collect();
        search(0..runs.len() as u64, None, |number| {
            let (seed, plan) = runs[usize::try_from(number).unwrap()].clone();
            let verdict = Verdict::of(seed, plan, sabotage);
            verdict.breaks(contract).then_some(verdict)
        })
    }

    /// Its file, with the schedule on one line.
    pub(super) fn text(&self) -> String {
        let fields = serde_json::to_value(self).unwrap();
        let mut lines = Vec::new();
        for field in ["broke", "open", "planted", "commit", "seed"] {
            if let Some(value) = fields.get(field) {
                lines.push(format!("  \"{field}\": {value}"));
            }
        }
        lines.push(format!("  \"schedule\": {}", self.schedule));
        format!("{{\n{}\n}}\n", lines.join(",\n"))
    }
}

pub(super) fn directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src/governor/simulation/corpus")
}

/// Every kept failure, by file name.
pub(super) fn all() -> Vec<(String, Kept)> {
    let files = std::fs::read_dir(directory()).unwrap();
    let mut kept: Vec<(String, Kept)> = files
        .map(|file| {
            let path = file.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = std::fs::read_to_string(&path).unwrap();
            let kept = serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("corpus/{name} does not read: {error}"));
            (name, kept)
        })
        .collect();
    kept.sort_by(|(a, _), (b, _)| a.cmp(b));
    kept
}

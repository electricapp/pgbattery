//! Whether a history of transactions is strictly serializable, from what its
//! clients saw alone.
//!
//! As Elle does: every element is written once, so a read of a list names each
//! write it holds in order, and the longest read of a list gives the order of
//! all of them. A register is read before it is overwritten, which gives the
//! version each write replaced. From the orders follow the dependencies:
//!
//! - `ww`: one transaction wrote the version after another's;
//! - `wr`: one read what another wrote;
//! - `rw`: one read the version that another replaced;
//! - `rt`: one was answered before another began.
//!
//! A cycle among them is a history that is not strictly serializable, and its
//! kind names the anomaly (Adya; Elle). Without one there is an order to run
//! the transactions in, and [`replay`] runs it. Only a history whose order
//! replays passes: one that this cannot decide, as when two overwrite a
//! register that neither had read, is an error.
//!
//! All of it is linear in the history but for the sorting by time and the maps
//! by key. Only a history already found wrong is searched for short cycles.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::time::Duration;

use super::postgres::{Key, Row};

/// What one transaction did, in the order it did it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Op {
    Read(Key, Row),
    Append(Key, u64),
    Set(Key, u64),
}

impl Op {
    const fn key(&self) -> Key {
        let (Self::Read(key, _) | Self::Append(key, _) | Self::Set(key, _)) = self;
        *key
    }

    /// What it read.
    pub(super) const fn row(&self) -> Option<&Row> {
        match self {
            Self::Read(_, row) => Some(row),
            Self::Append(..) | Self::Set(..) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fate {
    Committed,
    /// Its `COMMIT` was never answered: committed if anybody saw what it wrote.
    Unknown,
    Aborted,
}

#[derive(Debug, Clone)]
pub(super) struct Observed {
    pub name: String,
    pub fate: Fate,
    pub invoked: Duration,
    /// When its client had the answer, if it ever did.
    pub answered: Option<Duration>,
    pub ops: Vec<Op>,
}

/// Why a history is not strictly serializable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Anomaly {
    pub kind: &'static str,
    /// The transactions that show it.
    pub proof: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edge {
    Ww(Key),
    Wr(Key),
    Rw(Key),
    Rt,
}

/// A set of edge kinds.
#[derive(Clone, Copy)]
struct Kinds(u8);

const WW: Kinds = Kinds(1);
const WR: Kinds = Kinds(2);
const RW: Kinds = Kinds(4);
const RT: Kinds = Kinds(8);
const ANY: Kinds = WW.and(WR).and(RW).and(RT);

impl Kinds {
    const fn and(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    const fn has(self, edge: Edge) -> bool {
        let kind = match edge {
            Edge::Ww(_) => WW,
            Edge::Wr(_) => WR,
            Edge::Rw(_) => RW,
            Edge::Rt => RT,
        };
        self.0 & kind.0 != 0
    }
}

/// Each anomaly as one edge of a kind, and the kinds that lead back from it;
/// the worst first.
const CYCLES: [(&str, Kinds, Kinds); 8] = [
    ("G0", WW, WW),
    ("G1c", WR, WW.and(WR)),
    ("G-single", RW, WW.and(WR)),
    ("G2", RW, WW.and(WR).and(RW)),
    ("G0-realtime", WW, WW.and(RT)),
    ("G1c-realtime", WR, WW.and(WR).and(RT)),
    ("G-single-realtime", RW, WW.and(WR).and(RT)),
    ("G2-realtime", RW, WW.and(WR).and(RW).and(RT)),
];

/// Who wrote an element, and whether it was their last on that row.
#[derive(Clone, Copy)]
struct Written {
    by: usize,
    last: bool,
}

/// One transaction as the others could see it.
#[derive(Default)]
struct Summary {
    /// Rows as they were before it wrote them itself.
    reads: Vec<(Key, Row)>,
    /// The last element it left on each row it wrote.
    writes: Vec<(Key, u64)>,
}

struct Checker<'a> {
    history: &'a [Observed],
    written: BTreeMap<u64, Written>,
    /// By transaction; `None` for one that never happened.
    summaries: Vec<Option<Summary>>,
    /// Transactions, then one node for each answer: every transaction leads to
    /// its own, each to the next, and the last before it to a transaction that
    /// begins. That is all of `rt` in as many edges as there are transactions.
    edges: Vec<Vec<(usize, Edge)>>,
}

/// Err unless `history` is shown to be strictly serializable.
pub(super) fn check(history: &[Observed]) -> Result<(), Anomaly> {
    let order = find_order(history)?;
    replay(history, &order).map_err(|why| Anomaly {
        kind: "undecided",
        proof: format!("no cycle, and the order found does not explain it: {why}"),
    })
}

/// An order that keeps every dependency there is, as indices.
fn find_order(history: &[Observed]) -> Result<Vec<usize>, Anomaly> {
    let mut checker = Checker {
        history,
        written: BTreeMap::new(),
        summaries: Vec::new(),
        edges: vec![Vec::new(); history.len()],
    };
    checker.index_writes();
    checker.summarise()?;
    checker.order_versions()?;
    checker.order_time();
    checker.solve()
}

impl Checker<'_> {
    fn index_writes(&mut self) {
        for (by, transaction) in self.history.iter().enumerate() {
            let mut lasts: Vec<(Key, u64)> = Vec::new();
            for op in &transaction.ops {
                if let Op::Append(key, element) | Op::Set(key, element) = op {
                    self.written.insert(*element, Written { by, last: true });
                    match lasts.iter_mut().find(|(written, _)| written == key) {
                        Some((_, last)) => {
                            let earlier = std::mem::replace(last, *element);
                            self.written.insert(earlier, Written { by, last: false });
                        }
                        None => lasts.push((*key, *element)),
                    }
                }
            }
        }
    }

    /// Summarise every transaction that happened: the committed, and of the
    /// unknown those whose writes one of these saw.
    fn summarise(&mut self) -> Result<(), Anomaly> {
        self.summaries.resize_with(self.history.len(), || None);
        let committed = |transaction: &Observed| transaction.fate == Fate::Committed;
        let mut happened: Vec<usize> = (0..self.history.len())
            .filter(|index| committed(&self.history[*index]))
            .collect();
        while let Some(index) = happened.pop() {
            if self.summaries[index].is_some() {
                continue;
            }
            let summary = self.summary(index)?;
            for (_, row) in &summary.reads {
                let writers = row.iter().filter_map(|element| self.written.get(element));
                happened.extend(writers.map(|written| written.by).filter(|by| {
                    self.history[*by].fate == Fate::Unknown && self.summaries[*by].is_none()
                }));
            }
            self.summaries[index] = Some(summary);
        }
        Ok(())
    }

    /// What `index` read of others and left to them. Errs when it did not see
    /// its own writes, or one row two ways.
    fn summary(&self, index: usize) -> Result<Summary, Anomaly> {
        /// What a transaction knows of a row.
        enum Known {
            /// All of it.
            Row(Row),
            /// What it ends with.
            Tail(Row),
        }
        let mut summary = Summary::default();
        let mut known: Vec<(Key, Known)> = Vec::new();
        for op in &self.history[index].ops {
            let key = &op.key();
            let before = known.iter().position(|(seen, _)| seen == key);
            let before = before.map(|at| known.swap_remove(at).1);
            let after = match (op, before) {
                (Op::Read(_, row), None) => {
                    summary.reads.push((*key, row.clone()));
                    Known::Row(row.clone())
                }
                (Op::Read(_, row), Some(Known::Row(expected))) if *row == expected => {
                    Known::Row(expected)
                }
                (Op::Read(_, row), Some(Known::Tail(own))) if row.ends_with(&own) => {
                    let others = row[..row.len() - own.len()].to_vec();
                    summary.reads.push((*key, others));
                    Known::Row(row.clone())
                }
                (Op::Read(..), Some(_)) => {
                    return Err(self.anomaly("internal", &[index], "it did not see its own state"));
                }
                (Op::Append(_, element), Some(Known::Row(mut row))) => {
                    row.push(*element);
                    Known::Row(row)
                }
                (Op::Append(_, element), Some(Known::Tail(mut own))) => {
                    own.push(*element);
                    Known::Tail(own)
                }
                (Op::Append(_, element), None) => Known::Tail(vec![*element]),
                (Op::Set(_, element), _) => Known::Row(vec![*element]),
            };
            known.push((*key, after));
            if let Op::Append(key, element) | Op::Set(key, element) = op {
                summary.writes.retain(|(written, _)| written != key);
                summary.writes.push((*key, *element));
            }
        }
        Ok(summary)
    }

    fn anomaly(&self, kind: &'static str, shown_by: &[usize], why: &str) -> Anomaly {
        let mut proof = why.to_string();
        for index in shown_by {
            let others = shown_by.iter().filter(|other| *other != index);
            let shared: Vec<Key> = others
                .flat_map(|other| &self.history[*other].ops)
                .map(Op::key)
                .collect();
            let _ = write!(proof, "\n    {}", self.describe(*index, &shared));
        }
        Anomaly { kind, proof }
    }

    /// `index`, with what it did to the rows in `shared`, or to all if there
    /// are none.
    fn describe(&self, index: usize, shared: &[Key]) -> String {
        let Observed {
            name,
            fate,
            invoked,
            answered,
            ops,
        } = &self.history[index];
        let answered = answered.map_or("never".to_string(), |at| at.as_millis().to_string());
        let told = ops
            .iter()
            .filter(|op| shared.is_empty() || shared.contains(&op.key()));
        let told: Vec<String> = told.map(|op| format!("{op:?}")).collect();
        let more = match ops.len() - told.len() {
            0 => String::new(),
            more => format!(", and {more} more"),
        };
        format!(
            "{name} ({fate:?}, {}..{answered} ms): {}{more}",
            invoked.as_millis(),
            told.join(", ")
        )
    }

    fn link(&mut self, from: usize, to: usize, edge: Edge) {
        if from != to {
            self.edges[from].push((to, edge));
        }
    }

    /// Who committed `element`, for `reader`, which saw it as the last on a row.
    fn author(&self, reader: usize, element: u64) -> Result<usize, Anomaly> {
        let Some(written) = self.written.get(&element) else {
            let why = format!("nobody wrote {element}, which it read");
            return Err(self.anomaly("garbage read", &[reader], &why));
        };
        let writer = written.by;
        if self.history[writer].fate == Fate::Aborted {
            let why = format!("{element} was read and never committed");
            return Err(self.anomaly("G1a", &[writer, reader], &why));
        }
        if !written.last && writer != reader {
            let why = format!("{element} was read and its writer wrote that row again");
            return Err(self.anomaly("G1b", &[writer, reader], &why));
        }
        Ok(writer)
    }

    /// `ww`, `wr` and `rw`.
    fn order_versions(&mut self) -> Result<(), Anomaly> {
        let mut readers: BTreeMap<Key, Vec<(usize, Row)>> = BTreeMap::new();
        let mut writers: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        for (index, summary) in self.summaries.iter_mut().enumerate() {
            let Some(summary) = summary else { continue };
            for (key, row) in std::mem::take(&mut summary.reads) {
                readers.entry(key).or_default().push((index, row));
            }
            for (key, _) in &summary.writes {
                writers.entry(*key).or_default().push(index);
            }
        }
        for (key, writers) in &writers {
            let readers = readers.remove(key).unwrap_or_default();
            match key {
                Key::List(_) => self.order_list(*key, &readers, writers)?,
                Key::Register(_) => self.order_register(*key, &readers, writers)?,
            }
        }
        // Rows only the lost, the aborted or nobody wrote.
        for (_, unwritten) in readers {
            for (reader, row) in unwritten {
                if let Some(last) = row.last() {
                    self.author(reader, *last)?;
                }
            }
        }
        Ok(())
    }

    fn order_list(
        &mut self,
        key: Key,
        readers: &[(usize, Row)],
        writers: &[usize],
    ) -> Result<(), Anomaly> {
        let longest = readers.iter().max_by_key(|(_, row)| row.len());
        let (longest_reader, order) = longest.map_or((0, &[][..]), |(at, row)| (*at, &row[..]));
        let mut authors = Vec::with_capacity(order.len());
        for (reader, row) in readers {
            if let Some(last) = row.last() {
                self.author(*reader, *last)?;
            }
            let mut pairs = order.iter().zip(row);
            if let Some((one, other)) = pairs.find(|(one, other)| one != other) {
                let one = self.whole_author(longest_reader, *one)?;
                let other = self.whole_author(*reader, *other)?;
                let why = format!("both appended to the same version of {key:?}, as two read it");
                let shown_by = [one, other, longest_reader, *reader];
                return Err(self.anomaly("lost update", &shown_by, &why));
            }
        }
        for element in order {
            authors.push(self.whole_author(longest_reader, *element)?);
        }
        for pair in authors.windows(2) {
            self.link(pair[0], pair[1], Edge::Ww(key));
        }
        // Committed appends no read shows come after all that are shown. A
        // history that ends by reading every row has none, unless one was lost.
        let hidden: Vec<usize> = writers
            .iter()
            .filter(|writer| !authors.contains(writer))
            .copied()
            .collect();
        if let Some(last) = authors.last() {
            for hidden in &hidden {
                self.link(*last, *hidden, Edge::Ww(key));
            }
        }
        for (reader, row) in readers {
            if let Some(read) = row.len().checked_sub(1) {
                self.link(authors[read], *reader, Edge::Wr(key));
            }
            match authors.get(row.len()) {
                Some(next) => self.link(*reader, *next, Edge::Rw(key)),
                None => {
                    for hidden in &hidden {
                        self.link(*reader, *hidden, Edge::Rw(key));
                    }
                }
            }
        }
        Ok(())
    }

    /// The author of an element that need not be the last its row shows.
    fn whole_author(&self, reader: usize, element: u64) -> Result<usize, Anomaly> {
        match self.written.get(&element) {
            Some(Written { by, .. }) if self.history[*by].fate != Fate::Aborted => Ok(*by),
            _ => self.author(reader, element),
        }
    }

    fn order_register(
        &mut self,
        key: Key,
        readers: &[(usize, Row)],
        writers: &[usize],
    ) -> Result<(), Anomaly> {
        // Who replaced each version: the writer that read it.
        let mut replaced: BTreeMap<Option<u64>, usize> = BTreeMap::new();
        for (reader, row) in readers {
            if !writers.contains(reader) {
                continue;
            }
            if let Some(other) = replaced.insert(row.last().copied(), *reader) {
                let why = format!("both replaced the same version of {key:?}");
                return Err(self.anomaly("lost update", &[other, *reader], &why));
            }
        }
        for (reader, row) in readers {
            let version = row.last().copied();
            let next = replaced.get(&version).copied();
            if let Some(element) = version {
                let writer = self.author(*reader, element)?;
                self.link(writer, *reader, Edge::Wr(key));
                if next == Some(*reader) {
                    self.link(writer, *reader, Edge::Ww(key));
                }
            }
            if let Some(next) = next {
                self.link(*reader, next, Edge::Rw(key));
            }
        }
        Ok(())
    }

    /// `rt`, through one node for each answer.
    fn order_time(&mut self) {
        let happened = |index: &usize| self.summaries[*index].is_some();
        let happened: Vec<usize> = (0..self.history.len()).filter(happened).collect();
        let mut answers: Vec<(Duration, usize)> = happened
            .iter()
            .filter_map(|index| Some((self.history[*index].answered?, *index)))
            .collect();
        answers.sort_unstable();
        let first = self.edges.len();
        for (node, (_, index)) in (first..).zip(&answers) {
            self.edges.push(Vec::new());
            self.link(*index, node, Edge::Rt);
            if node > first {
                self.link(node - 1, node, Edge::Rt);
            }
        }
        for index in happened {
            let invoked = self.history[index].invoked;
            let before = answers.partition_point(|(answered, _)| *answered < invoked);
            if before > 0 {
                self.link(first + before - 1, index, Edge::Rt);
            }
        }
    }

    /// An order that keeps every edge, or the shortest cycle of the worst kind.
    fn solve(&self) -> Result<Vec<usize>, Anomaly> {
        let whole = vec![true; self.edges.len()];
        let (order, cyclic) = sort(&self.edges, &whole, ANY);
        if !cyclic.contains(&true) {
            let transactions = order.into_iter().filter(|node| *node < self.history.len());
            let happened = transactions.filter(|index| self.summaries[*index].is_some());
            return Ok(happened.collect());
        }
        let mut reversed = vec![Vec::new(); self.edges.len()];
        for (from, edges) in self.edges.iter().enumerate() {
            for (to, edge) in edges {
                reversed[*to].push((from, *edge));
            }
        }
        for (kind, first, rest) in CYCLES {
            // Neither what follows a cycle nor what leads to one is on it.
            let kinds = first.and(rest);
            let (_, follows) = sort(&self.edges, &cyclic, kinds);
            let (_, on_cycles) = sort(&reversed, &follows, kinds);
            if let Some(cycle) = self.shortest_cycle(&on_cycles, first, rest) {
                return Err(self.describe_cycle(kind, &cycle));
            }
        }
        unreachable!("every cycle has an edge of ww, wr or rw");
    }

    /// The shortest cycle with an edge of `first` and any others of `rest`.
    fn shortest_cycle(
        &self,
        among: &[bool],
        first: Kinds,
        rest: Kinds,
    ) -> Option<Vec<(usize, Edge)>> {
        let mut shortest: Option<Vec<(usize, Edge)>> = None;
        for from in (0..self.history.len()).filter(|node| among[*node]) {
            for (to, edge) in &self.edges[from] {
                if !first.has(*edge) || !among[*to] {
                    continue;
                }
                let bound = shortest.as_ref().map_or(usize::MAX, Vec::len);
                if let Some(back) = self.path(*to, from, among, rest, bound) {
                    let mut cycle = vec![(from, *edge)];
                    cycle.extend(back);
                    cycle.retain(|(node, _)| *node < self.history.len());
                    shortest = Some(cycle);
                }
            }
        }
        shortest
    }

    /// The path of `kinds` through the fewest transactions, when it makes a
    /// cycle of fewer than `bound`. The nodes of `rt` cost nothing.
    fn path(
        &self,
        from: usize,
        to: usize,
        among: &[bool],
        kinds: Kinds,
        bound: usize,
    ) -> Option<Vec<(usize, Edge)>> {
        let mut came: BTreeMap<usize, (usize, Edge)> = BTreeMap::new();
        let mut done = BTreeSet::new();
        // By transactions passed, the fewest first.
        let mut queue = VecDeque::from([(from, 1)]);
        while let Some((node, passed)) = queue.pop_front() {
            if node == to {
                let mut path = Vec::new();
                let mut at = to;
                while at != from {
                    let (before, edge) = came[&at];
                    path.push((before, edge));
                    at = before;
                }
                path.reverse();
                return Some(path);
            }
            if passed + 1 >= bound {
                return None;
            }
            if !done.insert(node) {
                continue;
            }
            for (next, edge) in &self.edges[node] {
                if !kinds.has(*edge) || !among[*next] || done.contains(next) {
                    continue;
                }
                let is_time = *next >= self.history.len();
                if is_time {
                    came.insert(*next, (node, *edge));
                    queue.push_front((*next, passed));
                } else if !came.contains_key(next) {
                    came.insert(*next, (node, *edge));
                    queue.push_back((*next, passed + 1));
                }
            }
        }
        None
    }

    fn describe_cycle(&self, kind: &'static str, transactions: &[(usize, Edge)]) -> Anomaly {
        let name = |index: usize| &self.history[index].name;
        let mut why = String::new();
        let next = transactions.iter().cycle().skip(1);
        for ((from, edge), (to, _)) in transactions.iter().zip(next) {
            let relation = match edge {
                Edge::Ww(key) => format!("wrote {key:?} before"),
                Edge::Wr(key) => format!("wrote what was read of {key:?} by"),
                Edge::Rw(key) => format!("read {key:?} without the write of"),
                Edge::Rt => "was answered before the start of".to_string(),
            };
            let _ = write!(why, "{} {relation} {}; ", name(*from), name(*to));
        }
        let indices: Vec<usize> = transactions.iter().map(|(index, _)| *index).collect();
        self.anomaly(kind, &indices, why.trim_end_matches("; "))
    }
}

/// Kahn's algorithm over the nodes in `among` and the edges of `kinds`: an
/// order that keeps every edge, and which nodes a cycle kept out of it.
fn sort(edges: &[Vec<(usize, Edge)>], among: &[bool], kinds: Kinds) -> (Vec<usize>, Vec<bool>) {
    let leads = |node: usize| {
        let edges = edges[node].iter().filter(|(_, edge)| kinds.has(*edge));
        edges.map(|(to, _)| *to)
    };
    let mut left = among.to_vec();
    let mut incoming = vec![0_usize; edges.len()];
    let inside = |node: &usize| among[*node];
    for node in (0..edges.len()).filter(inside) {
        for to in leads(node) {
            incoming[to] += 1;
        }
    }
    let mut order: Vec<usize> = (0..edges.len())
        .filter(|node| among[*node] && incoming[*node] == 0)
        .collect();
    let mut next = 0;
    while let Some(node) = order.get(next).copied() {
        next += 1;
        left[node] = false;
        for to in leads(node) {
            incoming[to] -= 1;
            if incoming[to] == 0 && among[to] {
                order.push(to);
            }
        }
    }
    (order, left)
}

/// Run `order` one transaction at a time from an empty database. Errs unless
/// every committed one runs, once, each reads what it read, and none runs
/// before one answered ahead of it.
///
/// This is the definition of strict serializability, with no graph in it.
fn replay(history: &[Observed], order: &[usize]) -> Result<(), String> {
    let runs: BTreeSet<usize> = order.iter().copied().collect();
    let left_out = |(index, transaction): &(usize, &Observed)| {
        transaction.fate == Fate::Committed && !runs.contains(index)
    };
    if let Some((_, transaction)) = history.iter().enumerate().find(left_out) {
        return Err(format!("{} committed and does not run", transaction.name));
    }
    if runs.len() != order.len() {
        return Err("a transaction runs twice".to_string());
    }
    let mut rows: BTreeMap<Key, Row> = BTreeMap::new();
    let mut latest: Option<&Observed> = None;
    for transaction in order.iter().map(|index| &history[*index]) {
        if let Some(earlier) = latest
            && transaction.answered.is_some_and(|at| at < earlier.invoked)
        {
            return Err(format!(
                "{} was answered before {} began, and runs after it",
                transaction.name, earlier.name
            ));
        }
        if latest.is_none_or(|earlier| earlier.invoked < transaction.invoked) {
            latest = Some(transaction);
        }
        for op in &transaction.ops {
            match op {
                Op::Append(key, element) => rows.entry(*key).or_default().push(*element),
                Op::Set(key, element) => {
                    rows.insert(*key, vec![*element]);
                }
                Op::Read(key, seen) => {
                    let row = rows.get(key).map_or_default(Vec::as_slice);
                    if row != seen {
                        return Err(format!(
                            "{} read {seen:?} from {key:?}, which held {row:?}",
                            transaction.name
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const X: Key = Key::List(1);
    const Y: Key = Key::List(2);
    const R: Key = Key::Register(3);

    fn transaction(invoked: u64, answered: u64, ops: &[Op]) -> Observed {
        Observed {
            name: format!("T{invoked}"),
            fate: Fate::Committed,
            invoked: Duration::from_millis(invoked),
            answered: Some(Duration::from_millis(answered)),
            ops: ops.to_vec(),
        }
    }

    fn unanswered(invoked: u64, ops: &[Op]) -> Observed {
        Observed {
            fate: Fate::Unknown,
            answered: None,
            ..transaction(invoked, 0, ops)
        }
    }

    fn read(key: Key, row: &[u64]) -> Op {
        Op::Read(key, row.to_vec())
    }

    fn kind(history: &[Observed]) -> &'static str {
        check(history).map_or_else(|anomaly| anomaly.kind, |()| "none")
    }

    fn assert_accepted(history: &[Observed]) {
        assert_eq!(check(history), Ok(()));
    }

    /// Two overwrote a register that neither had read. Only the last read tells
    /// in which order, and no dependency carries that.
    #[test]
    fn a_history_it_cannot_decide_is_an_error() {
        let history = [
            transaction(0, 9, &[Op::Set(R, 1)]),
            transaction(1, 8, &[Op::Set(R, 2)]),
            transaction(10, 11, &[read(R, &[1])]),
        ];
        assert_eq!(kind(&history), "undecided");
    }

    #[test]
    fn a_write_that_took_effect_twice_is_found() {
        let history = [
            transaction(0, 1, &[Op::Append(X, 1)]),
            transaction(2, 3, &[read(X, &[1, 1])]),
        ];
        assert_ne!(kind(&history), "none");
    }

    #[test]
    fn concurrent_transactions_may_run_in_any_order() {
        assert_accepted(&[
            transaction(0, 9, &[read(X, &[1]), Op::Append(X, 2)]),
            transaction(1, 8, &[Op::Append(X, 1)]),
            transaction(2, 7, &[read(X, &[])]),
            transaction(10, 11, &[read(X, &[1, 2])]),
        ]);
    }

    /// T10 missed T0's write, which was answered before it began.
    #[test]
    fn a_stale_read_is_g_single_in_real_time() {
        let mut history = [
            transaction(0, 9, &[Op::Append(X, 1)]),
            transaction(10, 11, &[read(X, &[])]),
        ];
        let anomaly = check(&history).unwrap_err();
        assert_eq!(anomaly.kind, "G-single-realtime");
        assert!(anomaly.proof.contains("T10") && anomaly.proof.contains("T0 "));
        // Concurrent, it is only early.
        history[1].invoked = Duration::from_millis(9);
        assert_accepted(&history);
    }

    #[test]
    fn a_read_that_goes_back_is_g_single_in_real_time() {
        let history = [
            transaction(0, 90, &[Op::Append(X, 1)]),
            transaction(1, 2, &[read(X, &[1])]),
            transaction(3, 4, &[read(X, &[])]),
        ];
        assert_eq!(kind(&history), "G-single-realtime");
    }

    #[test]
    fn an_acknowledged_append_no_read_shows_is_found() {
        let history = [
            transaction(0, 1, &[Op::Append(X, 1)]),
            transaction(2, 3, &[Op::Append(X, 2)]),
            transaction(4, 5, &[read(X, &[1])]),
        ];
        assert_eq!(kind(&history), "G-single-realtime");
    }

    #[test]
    fn an_unanswered_commit_counts_once_seen_and_not_before() {
        let mut history = vec![
            unanswered(0, &[Op::Append(X, 1)]),
            transaction(5, 6, &[read(X, &[])]),
        ];
        assert_accepted(&history);
        // It may take effect long after its client gave up.
        history.push(transaction(7, 8, &[read(X, &[1])]));
        assert_accepted(&history);
        // But not and then be gone.
        history.push(transaction(9, 10, &[read(X, &[])]));
        assert_eq!(kind(&history), "G-single-realtime");
    }

    /// Two that each read the row the other appends to.
    #[test]
    fn write_skew_is_g2() {
        let history = [
            transaction(0, 9, &[read(X, &[]), Op::Append(Y, 1)]),
            transaction(1, 8, &[read(Y, &[]), Op::Append(X, 2)]),
        ];
        assert_eq!(kind(&history), "G2");
    }

    /// The same through a third that real time puts between them.
    #[test]
    fn write_skew_around_an_answer_is_g2_in_real_time() {
        let history = [
            transaction(0, 90, &[read(X, &[]), Op::Append(Y, 1)]),
            transaction(1, 2, &[Op::Append(X, 2)]),
            transaction(3, 4, &[read(Y, &[])]),
        ];
        assert_eq!(kind(&history), "G2-realtime");
    }

    #[test]
    fn half_of_a_transaction_is_g_single() {
        let history = [
            transaction(0, 9, &[Op::Append(X, 1), Op::Append(Y, 2)]),
            transaction(1, 8, &[read(X, &[1]), read(Y, &[])]),
        ];
        assert_eq!(kind(&history), "G-single");
    }

    #[test]
    fn two_that_read_each_other_are_g1c() {
        let history = [
            transaction(0, 9, &[Op::Append(X, 1), read(Y, &[2])]),
            transaction(1, 8, &[Op::Append(Y, 2), read(X, &[1])]),
        ];
        assert_eq!(kind(&history), "G1c");
        let history = [
            transaction(0, 1, &[read(X, &[2])]),
            transaction(5, 6, &[Op::Append(X, 2)]),
        ];
        assert_eq!(kind(&history), "G1c-realtime");
    }

    #[test]
    fn writes_in_two_orders_are_g0() {
        let history = [
            transaction(0, 9, &[Op::Append(X, 1), Op::Append(Y, 2)]),
            transaction(1, 8, &[Op::Append(X, 3), Op::Append(Y, 4)]),
            transaction(10, 11, &[read(X, &[1, 3]), read(Y, &[4, 2])]),
        ];
        assert_eq!(kind(&history), "G0");
        let history = [
            transaction(0, 1, &[Op::Append(X, 1)]),
            transaction(2, 3, &[Op::Append(X, 2)]),
            transaction(4, 5, &[read(X, &[2, 1])]),
        ];
        assert_eq!(kind(&history), "G0-realtime");
    }

    #[test]
    fn a_read_of_an_aborted_write_is_g1a() {
        let mut history = [
            transaction(0, 9, &[Op::Append(X, 1)]),
            transaction(1, 8, &[Op::Append(X, 2)]),
            transaction(10, 11, &[read(X, &[1, 2])]),
        ];
        history[0].fate = Fate::Aborted;
        assert_eq!(kind(&history), "G1a");
        history[0].fate = Fate::Committed;
        history[1].fate = Fate::Aborted;
        assert_eq!(kind(&history), "G1a");
    }

    #[test]
    fn a_read_between_two_writes_of_one_transaction_is_g1b() {
        let history = [
            transaction(0, 9, &[Op::Append(X, 1), Op::Append(X, 2)]),
            transaction(1, 8, &[read(X, &[1])]),
        ];
        assert_eq!(kind(&history), "G1b");
    }

    #[test]
    fn a_register_replaced_twice_is_a_lost_update() {
        let first = transaction(0, 1, &[read(R, &[]), Op::Set(R, 1)]);
        let from_the_first = [read(R, &[1]), Op::Set(R, 2)];
        let from_the_same = [read(R, &[]), Op::Set(R, 2)];
        let last = transaction(8, 9, &[read(R, &[2])]);
        assert_accepted(&[
            first.clone(),
            transaction(2, 3, &from_the_first),
            last.clone(),
        ]);
        let history = [first, transaction(0, 3, &from_the_same), last];
        assert_eq!(kind(&history), "lost update");
    }

    #[test]
    fn a_list_version_appended_to_twice_is_a_lost_update() {
        let history = [
            transaction(0, 9, &[Op::Append(X, 1)]),
            transaction(0, 9, &[Op::Append(X, 2)]),
            transaction(0, 9, &[read(X, &[1, 2])]),
            transaction(0, 9, &[read(X, &[2])]),
        ];
        assert_eq!(kind(&history), "lost update");
    }

    #[test]
    fn a_transaction_sees_its_own_writes() {
        assert_accepted(&[transaction(
            0,
            1,
            &[Op::Append(X, 1), read(X, &[1]), Op::Append(X, 2)],
        )]);
        let blind = [transaction(0, 1, &[Op::Append(X, 1), read(X, &[])])];
        assert_eq!(kind(&blind), "internal");
    }

    /// The replay is the definition, so it has to refuse what is wrong in each
    /// of the two ways an order can be.
    #[test]
    fn a_wrong_order_does_not_replay() {
        let history = [
            transaction(0, 1, &[Op::Append(X, 1)]),
            transaction(2, 3, &[read(X, &[1])]),
            transaction(4, 5, &[read(X, &[1])]),
        ];
        assert_eq!(replay(&history, &[0, 1, 2]), Ok(()));
        assert!(replay(&history, &[1, 0, 2]).unwrap_err().contains("read"));
        let late = replay(&history, &[0, 2, 1]).unwrap_err();
        assert!(late.contains("answered before"), "{late}");
        let short = replay(&history, &[0, 1]).unwrap_err();
        assert!(short.contains("does not run"), "{short}");
        assert!(replay(&history, &[0, 1, 1, 2]).is_err());
    }
}

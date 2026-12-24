#!/usr/bin/env -S uv run --project testing python
"""Self-tests for the join-edge harness.

The live cases each drive one edge and read one observable back. What is tested
here is the reading: the target choice that keeps a case pointed at the edge it
was written for, and the parsing that turns an answer into a verdict. A checker
that cannot fail is worse than no checker, so every case below has its
inversion.
"""

from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import api_models
import fault_primitives as fp
import join_edges as je
import settle
from harness_fakes import VirtualClock


class WipeTargetTests(unittest.TestCase):
    """Wiping the bootstrap node exercises re-provisioning, not a rejoin.

    It answers an empty data directory with `initdb`, so a case that means to
    watch a join would instead be watching a node mint a new lineage.
    """

    def test_the_bootstrap_node_is_never_the_wipe_target(self) -> None:
        for leader in fp.NODES:
            self.assertIn(je.wipe_target(leader), fp.JOINING_NODES)

    def test_the_leader_is_never_the_wipe_target(self) -> None:
        """The case deposes the leader; wiping it too tests nothing."""
        for leader in fp.NODES:
            self.assertNotEqual(je.wipe_target(leader), leader)

    def test_no_target_is_an_error_rather_than_a_silent_skip(self) -> None:
        """A topology with one joining node that is also the leader leaves
        nothing to wipe. Raising says so; returning the leader would wipe the
        cluster's only source."""
        joining = fp.JOINING_NODES
        try:
            fp.JOINING_NODES = (joining[0],)  # type: ignore[misc]
            with self.assertRaises(je.EdgeError):
                je.wipe_target(joining[0])
        finally:
            fp.JOINING_NODES = joining  # type: ignore[misc]


class LineageTests(unittest.TestCase):
    """The bootstrap-wiped case turns on one number: does the returning node
    report the cluster's lineage, or one it minted itself?"""

    def test_a_reported_lineage_is_read(self) -> None:
        parsed = api_models.parse(
            api_models.ClusterIdentity,
            '{"node_id": 1, "cluster_lineage": 7675741024400711708}',
        )
        self.assertEqual(parsed.cluster_lineage, 7_675_741_024_400_711_708)

    def test_a_node_with_no_data_directory_reports_no_lineage(self) -> None:
        """A witness has nothing to compare, which is not a mismatch."""
        parsed = api_models.parse(
            api_models.ClusterIdentity, '{"node_id": 4, "cluster_lineage": null}'
        )
        self.assertIsNone(parsed.cluster_lineage)

    def test_an_unreadable_body_is_not_a_lineage(self) -> None:
        """An unreachable node must not read as agreement with anything."""
        self.assertIsNone(api_models.parse_or_none(api_models.ClusterIdentity, "not json"))
        self.assertIsNone(api_models.parse_or_none(api_models.ClusterIdentity, ""))


class MemberIdTests(unittest.TestCase):
    def test_members_are_read_as_ids(self) -> None:
        body = (
            '{"success": true, "message": "3 members in cluster", "members": ['
            '{"node_id": 1, "addr": "172.28.0.11:5433", "role": "Voter"},'
            '{"node_id": 2, "addr": "172.28.0.12:5433", "role": "Voter"},'
            '{"node_id": 3, "addr": "172.28.0.13:5433", "role": "Voter"}]}'
        )
        self.assertEqual(api_models.parse(api_models.Members, body).node_ids, {1, 2, 3})

    def test_a_node_that_cannot_say_is_not_a_cluster_without_members(self) -> None:
        """Read as an empty set, it is a changed membership to one case and
        "no phantom member" to another."""
        no_answer = (7, "")
        not_json = (0, "<html>502</html>")
        no_log_yet = (0, '{"success": true, "message": "0 members in cluster", "members": []}')
        for answer in (no_answer, not_json, no_log_yet):
            with (
                self.subTest(answer),
                mock.patch.object(je, "_sh", return_value=answer),
                self.assertRaises(je.EdgeError),
            ):
                je.member_ids("node2")


class OrphanSlotTests(unittest.TestCase):
    def verdict(self, *listed: list[str] | None) -> je.Result:
        """The case against a leader that lists these slots, one after another."""
        with (
            mock.patch.object(settle, "healthy_leader", return_value="node1"),
            mock.patch.object(fp, "find_raft_leader", return_value="node1"),
            mock.patch.object(je, "_psql", return_value=(0, "")),
            mock.patch.object(je, "slot_names", side_effect=[*listed, *([listed[-1]] * 200)]),
            mock.patch("time.sleep", side_effect=self.clock.sleep),
            mock.patch("time.monotonic", self.clock.monotonic),
        ):
            return je.run_orphan_slot()

    def setUp(self) -> None:
        self.clock = VirtualClock()

    def test_a_leader_that_does_not_answer_has_dropped_nothing(self) -> None:
        both = ["operator_keepme", "replica_99"]
        self.assertFalse(self.verdict(both, None).ok)
        self.assertTrue(self.verdict(both, None, ["operator_keepme"]).ok)

    def test_only_the_orphan_may_go(self) -> None:
        both = ["operator_keepme", "replica_99"]
        self.assertFalse(self.verdict(both, both).ok)
        self.assertFalse(self.verdict(both, ["replica_1"]).ok)

    def test_the_slot_prefix_comes_from_the_rust_source(self) -> None:
        """A slot named anything else is a foreign slot the reconciler
        deliberately never drops, so a harness that spelled it itself would
        assert against a name nothing owns — which is how this case first
        reported a failure that was its own."""
        self.assertEqual(fp.replication_slot_prefix(), "replica_")


class ResultTests(unittest.TestCase):
    def test_a_failing_case_is_not_ok(self) -> None:
        self.assertFalse(je.Result(je.Case.ORPHAN_SLOT, "still present", ok=False).ok)

    def test_every_case_is_dispatched(self) -> None:
        """A case in the enum with no arm in `run` would silently take the
        final else and drive the wrong edge."""
        self.assertEqual(
            {c.value for c in je.Case},
            {
                "deposed-mid-copy",
                "clone-interrupted",
                "orphan-slot",
                "bootstrap-wiped",
                "voter-emptied",
                "stale-lock",
            },
        )


class MidCopyTests(unittest.TestCase):
    def scripts_run(self, *, copying: bool) -> list[str]:
        ran: list[str] = []

        def exec_in(_node: str, script: str) -> fp.CommandResult:
            ran.append(script)
            return fp.CommandResult(int(script == je.MID_COPY and not copying), "", "")

        with (
            mock.patch.object(fp, "wipe_node_state"),
            mock.patch.object(fp, "start_container"),
            mock.patch.object(fp, "exec_in", exec_in),
            mock.patch.object(je, "COPY_BEGINS_S", 0.0),
        ):
            try:
                je.wipe_and_start_cloning("node3")
            except je.EdgeError as exc:
                ran.append(str(exc))
        return ran

    def test_only_the_first_clone_is_slow(self) -> None:
        self.assertEqual(
            self.scripts_run(copying=True), [je.SLOW_CLONE, je.MID_COPY, je.unwrap(je.CLONE)]
        )

    def test_a_clone_not_caught_half_way_is_no_fault(self) -> None:
        """Killing a node whose copy had ended, or never began, tests nothing.
        The next case gets its fast clone all the same."""
        *_, last, error = self.scripts_run(copying=False)
        self.assertEqual(last, je.unwrap(je.CLONE))
        self.assertIn("half way through a clone", error)


class WrapTests(unittest.TestCase):
    """A wrapper that never ran its script would leave a case without its fault."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.program = Path(tmp.name) / "program"
        self.program.write_text('#!/bin/sh\necho "$@"\n', encoding="utf-8")
        self.program.chmod(0o755)

    def sh(self, script: str) -> str:
        done = subprocess.run(["sh", "-c", script], check=True, capture_output=True, text=True)
        return done.stdout.strip()

    def test_the_script_runs_in_place_of_the_program_until_it_is_unwrapped(self) -> None:
        program = str(self.program)
        self.sh(je.wrap(program, 'exec "$0.real" --max-rate=32 "$@"'))
        self.assertEqual(self.sh(f"{program} -d 'a b'"), "--max-rate=32 -d a b")
        self.sh(je.unwrap(program))
        self.assertEqual(self.sh(f"{program} -d 'a b'"), "-d a b")


class StaleLockTests(unittest.TestCase):
    def verdict(self, refusal: str, *, serves: bool) -> je.Result:
        said = fp.CommandResult(0, refusal, "")
        with (
            mock.patch.object(settle, "healthy_leader", return_value="node1"),
            mock.patch.object(fp, "exec_in", return_value=said),
            mock.patch.object(je, "_pg_answers", return_value=serves),
            mock.patch.object(je, "STALE_LOCK_TIMEOUT_S", 0.0),
        ):
            return je.run_stale_lock()

    def test_a_node_that_serves_past_the_refused_lock_passes(self) -> None:
        self.assertTrue(self.verdict("HINT:  Is another postmaster (PID 8)", serves=True).ok)

    def test_a_node_that_stays_down_fails(self) -> None:
        self.assertFalse(self.verdict("HINT:  Is another postmaster (PID 8)", serves=False).ok)

    def test_a_lock_postgresql_does_not_mind_is_no_fault(self) -> None:
        with self.assertRaisesRegex(je.EdgeError, "does not mind"):
            self.verdict("LOG:  database system is ready to accept connections", serves=True)
        self.assertFalse(self.verdict("", serves=True).ok)


if __name__ == "__main__":
    unittest.main()

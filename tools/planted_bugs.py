#!/usr/bin/env python3
"""Put each bug back and check that the crash simulator notices.

A simulator that reports no violations means nothing until it has been seen to
report one. For every bug below this copies the repository to a temporary
folder, edits the copy, and runs the simulator on it. The bug counts as caught
when some schedule reports a violation.

Some bugs are out of the random schedules' reach: they need a rare chain of
events, or they sit in code the simulated disk replaces. Those are listed in
UNIT_TEST_ONLY and have to fail the Raft or storage unit tests instead.

    python3 tools/planted_bugs.py
    python3 tools/planted_bugs.py --seeds 20000 --only "vote not saved"
"""

import argparse
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAFT, LOG, SNAP = "internal/raft/raft.go", "internal/raft/log.go", "internal/raft/snapshot.go"
SERVER = "internal/server/server.go"
READ = "internal/raft/read.go"
PREVOTE = "internal/raft/prevote.go"
DISK, DISKSNAP = "internal/storage/storage.go", "internal/storage/snapshot.go"
REALDISK = "internal/storage/fs.go"

SAVE = """	if err := s.store.SaveSnapshot(s.node.Snapshot()); err != nil {
		panic(fmt.Sprintf("server: durable snapshot write failed, cannot safely continue: %v", err))
	}
"""
REWRITE = """	if err := s.store.Compact(s.node.FirstIndex()-1, s.node.Term(), s.node.VotedFor(), s.node.Entries()[1:]); err != nil {
		panic(fmt.Sprintf("server: durable log compaction failed, cannot safely continue: %v", err))
	}
"""
NOTE = """	// After the snapshot is durable, and only then. Reversed, a crash between
	// the two loses every entry the snapshot was meant to replace.
"""

# (name, where it came from, file, text to replace, replacement)
# "found" bugs were in the code before the simulator and are put back as they
# were. "planted" ones are mistakes that are easy to make and were never here.
BUGS = [
    ("installed snapshot acknowledged as the whole log", "found", SNAP,
     "Match: s.Index})", "Match: n.log.lastIndex()})"),
    ("repeated snapshot acknowledged as the whole log", "found", SNAP,
     "Match: n.log.committed})", "Match: n.log.lastIndex()})"),
    ("old append below the snapshot acknowledged as the whole log", "found", LOG,
     "return lastNew, true\n\t}\n\tif !l.matchTerm", "return l.lastIndex(), true\n\t}\n\tif !l.matchTerm"),
    ("interrupted install not finished at startup", "found", SERVER,
     "if snap != nil && len(entries) > 0 && entries[0].Index <= snap.Index {", "if false {"),
    ("log that contradicts the snapshot kept at startup", "found", RAFT,
     "if e.Index == n.log.offset() && e.Term != n.log.term(e.Index) {", "if e.Index == 0 {"),
    ("request skipped by a snapshot never answered", "found", SERVER,
     "if idx <= s.lastApplied {", "if idx == 0 {"),
    ("request whose entry was thrown away never answered", "found", SERVER,
     "if !s.canStillApply(idx, pe.term) {", "if false {"),
    ("removed node with the longest log will not campaign", "found", RAFT,
     "return i > n.log.committed && n.configAt(i-1).IsVoter(n.id)", "return i == 1<<63 && n.configAt(i-1).IsVoter(n.id)"),
    ("newer candidate ignored by a node with an old configuration", "found", RAFT,
     "!n.config.IsVoter(m.From) && !n.log.newer(m.LogIndex, m.LogTerm)", "!n.config.IsVoter(m.From)"),
    ("new log file's directory entry not synced", "found", DISK,
     "if err := fsys.SyncDir(filepath.Dir(path)); err != nil {",
     "if err := func() error { _ = filepath.Dir(path); return nil }(); err != nil {"),
    ("stranger's rejection answered from an impossible index", "found", RAFT,
     "if n.next[to] == 0 {", "if false {"),
    ("directory fsync error dropped", "found", REALDISK,
     "\tif err != nil {\n\t\treturn err\n\t}\n\tdefer d.Close()", "\tif err != nil {\n\t\treturn nil\n\t}\n\tdefer d.Close()"),
    ("new data directory's name not synced", "found", REALDISK,
     "return sync(parent)", "return nil"),
    ("recovered log trusted without an fsync", "found", DISK,
     "out.err = f.Sync()", "out.err = nil"),
    ("log cut at a damaged record although a later write follows", "found", DISK,
     "if next < 0 {", "if true {"),
    ("torn write taken for damage", "planted", DISK,
     "case recState, recTruncate, recFirstEntry, recDisk:\n\t\tdefault:", "case recState, recTruncate, recFirstEntry, recDisk, recTypedEntry:\n\t\tdefault:"),
    ("new write shares a sector with the last one", "found", DISK,
     "if n == blockSize {", "if true {"),
    ("copied log not filled up to a whole block", "planted", DISK,
     "_, _ = out.Write(padding(out.size))", "_ = padding"),
    ("install keeps conflicting log entries", "planted", SNAP,
     "if n.log.matchTerm(s.Index, s.Term) {", "if n.log.has(s.Index) {"),
    ("old log kept below a snapshot that contradicts it", "planted", SNAP,
     "if at < 0 || entries[at].Term != n.snap.Term {", "if at < 0 {"),
    ("snapshot index not saved", "planted", DISKSNAP,
     "binary.BigEndian.PutUint64(body[0:8], s.Index)", "binary.BigEndian.PutUint64(body[0:8], 0)"),
    ("log shortened before the snapshot is saved", "planted", SERVER,
     SAVE + NOTE + REWRITE, REWRITE + SAVE),
    ("snapshot renamed into place without fsync", "planted", DISKSNAP,
     'if err := f.Sync(); err != nil {\n\t\tgiveBack(f)\n\t\treturn fmt.Errorf("storage: fsync snapshot',
     'if err := error(nil); err != nil {\n\t\tgiveBack(f)\n\t\treturn fmt.Errorf("storage: fsync snapshot'),
    ("snapshot rename without directory fsync", "planted", DISKSNAP,
     'rename snapshot into place: %w", err)\n\t}\n\treturn s.fs.SyncDir(filepath.Dir(s.path))',
     'rename snapshot into place: %w", err)\n\t}\n\treturn nil'),
    ("snapshot does not carry the membership", "planted", SNAP,
     "n.base = s.Config\n\tn.snap = s\n\tn.pending = s", "n.snap = s\n\tn.pending = s"),
    ("vote not saved", "planted", SERVER,
     "if s.node.Term() != before.term || s.node.VotedFor() != before.vote {", "if s.node.Term() != before.term {"),
    ("overtaken acknowledgement takes back a newer one", "found", RAFT,
     "n.match[m.From] = max(n.match[m.From], m.Match)", "n.match[m.From] = m.Match"),
    ("writes during a snapshot wait for a heartbeat", "found", RAFT,
     "delete(n.held, m.From)\n\t\tn.sendAppend(m.From)", "delete(n.held, m.From)"),
    ("long conflicting tail backed up one entry at a time", "found", LOG,
     "for prev > l.committed && l.term(prev) == t {\n\t\tprev--\n\t}\n\treturn prev, t", "return l.lastIndex(), t"),
    ("whole term resent for a short conflicting tail", "found", RAFT,
     "next = max(next, n.log.lastOfTerm(m.LogTerm)+1)", "next = max(next, 1)"),
    ("late rejection rewinds a follower", "found", RAFT,
     "if refused <= match {", "if false {"),
    ("every copy of a rejection is answered", "found", RAFT,
     "if refused != asked {", "if false {"),
    ("hint below what a restarted follower confirmed is ignored", "found", RAFT,
     "if refused <= match {", "if m.Match < match {"),
    ("answer to the first copy of a piece brings nothing", "found", RAFT,
     "m.Match >= n.first[m.From]", "m.Match >= n.held[m.From]"),
    ("read during a membership change asks only the new voters", "planted", READ,
     "!n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.readAck[id] == n.readSent })",
     "!majority(n.config.Voters, func(id uint64) bool { return id == n.id || n.readAck[id] == n.readSent })"),
    ("read answered without asking a majority", "planted", READ,
     "!n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.readAck[id] == n.readSent })", "false"),
    ("read counts answers given before it arrived", "planted", READ,
     "n.readAck[id] == n.readSent })", "n.readAck[id] != 0 })"),
    ("read joins the round that is already out", "planted", READ,
     "return n.readSent + 1, index, true", "return n.readSent, index, true"),
    ("new leader reads before its first entry commits", "planted", READ,
     "index = max(n.log.committed, n.termStart)", "index = n.log.committed"),
    ("votes from the pre-vote count in the election", "planted", RAFT,
     "n.vote = n.id // vote for self\n\tn.lead = None\n\tn.votes = map[uint64]bool{n.id: true}",
     "n.vote = n.id // vote for self\n\tn.lead = None\n\tn.votes[n.id] = true"),
    ("a pre-vote raises the term", "planted", PREVOTE,
     "return m.Type != MsgPreVote && (m.Type != MsgPreVoteResp || m.Reject)", "return true"),
    ("pre-vote granted although the leader is alive", "planted", PREVOTE,
     "m.Term > n.term && !n.hearsLeader() && n.log", "m.Term > n.term && n.log"),
    ("pre-vote granted to a node with an older log", "planted", PREVOTE,
     " && n.log.upToDate(m.LogIndex, m.LogTerm)", ""),
    ("refused pre-vote does not tell the newer term", "planted", PREVOTE,
     "Term: n.term, Reject: true})", "Term: min(n.term, m.Term-1), Reject: true})"),
    ("leader without a majority keeps leading", "planted", PREVOTE,
     "if !n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.heard[id] }) {", "if false {"),
    ("check-quorum counts answers from long ago", "planted", PREVOTE,
     "\tclear(n.heard)\n", ""),
    ("new voters get no time to answer the leader", "planted", RAFT,
     "\t\tn.sinceCheck = 0 // new voters get the full time to answer\n", ""),
    ("check-quorum asks only the new voters", "planted", PREVOTE,
     "!n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.heard[id] })",
     "!majority(n.config.Voters, func(id uint64) bool { return id == n.id || n.heard[id] })"),
    ("removed node that missed the news is never told", "found", PREVOTE,
     "\tn.sendAppend(m.From)\n", ""),
    ("removed node in a newer term deposes the leader", "planted", PREVOTE,
     " || m.Term > n.term+1 ||", " ||"),
]

UNIT_TEST_ONLY = {
    "old append below the snapshot acknowledged as the whole log",
    "stranger's rejection answered from an impossible index",
    "directory fsync error dropped",
    "new data directory's name not synced",
    # On its first start a node also renames a log with its disk's number into place.
    "new log file's directory entry not synced",
    # The simulated disk loses writes. It does not damage what it has kept.
    "log cut at a damaged record although a later write follows",
    # These two only cost time, and the simulator checks answers, not speed.
    "overtaken acknowledgement takes back a newer one",
    "writes during a snapshot wait for a heartbeat",
    "whole term resent for a short conflicting tail",
    "late rejection rewinds a follower",
    "every copy of a rejection is answered",
    "answer to the first copy of a piece brings nothing",
    # Needs a restart between two messages of one catch-up.
    "hint below what a restarted follower confirmed is ignored",
    # Needs a leader replaced in the middle of a change, and a read at that moment.
    "read during a membership change asks only the new voters",
    # Rare since nodes ask before an election: it no longer showed in 5,000 schedules.
    "newer candidate ignored by a node with an old configuration",
    # Rare: 12 to 16 of 60,000 schedules see it, so a run of 5,000 can miss it.
    "installed snapshot acknowledged as the whole log",
    # The simulator saw it once in 200,000 schedules.
    "long conflicting tail backed up one entry at a time",
    # Rare: one seed in 5,000 sees it.
    "read joins the round that is already out",
    # Who may disturb the cluster is no question of safety, and the simulator
    # heals every fault before it asks whether the cluster works.
    "a pre-vote raises the term",
    "pre-vote granted although the leader is alive",
    "pre-vote granted to a node with an older log",
    "refused pre-vote does not tell the newer term",
    "leader without a majority keeps leading",
    "check-quorum counts answers from long ago",
    "check-quorum asks only the new voters",
    "new voters get no time to answer the leader",
    # The simulator does not count what waits on a removed node that was never told.
    "removed node that missed the news is never told",
    "removed node in a newer term deposes the leader",
}

SUMMARY = re.compile(r"(\d+) schedules, (\d+) with a violation")


def simulate(tree: Path, seeds: int) -> tuple[int, int, str]:
    """Returns (schedules, schedules with a violation, output)."""
    run = subprocess.run(
        ["go", "test", "./internal/server/", "-run", "TestSimCrashSchedules", "-v", "-count=1",
         f"-quorum.sim.seeds={seeds}", "-timeout", "20m"],
        cwd=tree, capture_output=True, text=True,
    )
    found = SUMMARY.search(run.stdout)
    if not found:
        sys.exit(f"the simulator did not run to the end:\n{run.stdout[-3000:]}\n{run.stderr[-3000:]}")
    return int(found[1]), int(found[2]), run.stdout


def unit_tests_fail(tree: Path) -> bool:
    run = subprocess.run(["go", "test", "./internal/raft/", "./internal/storage/", "-count=1"],
                         cwd=tree, capture_output=True, text=True)
    return "--- FAIL" in run.stdout


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--seeds", type=int, default=5000, help="schedules per bug (default %(default)s)")
    parser.add_argument("--only", help="run only the bugs whose name contains this")
    args = parser.parse_args()
    bugs = [b for b in BUGS if not args.only or args.only in b[0]]

    with tempfile.TemporaryDirectory(prefix="planted-") as tmp:
        tree = Path(tmp) / "tree"
        shutil.copytree(ROOT, tree, ignore=shutil.ignore_patterns(".git", "dashboard", "lincheck", "node_modules"))

        _, failed, out = simulate(tree, args.seeds)
        if failed:
            sys.exit(f"the unchanged code already fails, so nothing below would mean anything:\n{out[-3000:]}")
        print(f"unchanged code: 0 of {args.seeds} schedules report a violation\n")
        print(f"{'bug':<62}{'origin':<9}schedules that caught it")

        missed = by_unit_test = 0
        for name, origin, file, old, new in bugs:
            path = tree / file
            clean = path.read_text()
            if clean.count(old) != 1:
                sys.exit(f"{name!r}: expected the text exactly once in {file}, found {clean.count(old)}")
            path.write_text(clean.replace(old, new))
            total, failed, _ = simulate(tree, args.seeds)
            result = f"{failed} of {total}"
            if not failed:
                if name in UNIT_TEST_ONLY and unit_tests_fail(tree):
                    by_unit_test += 1
                    result += "; a unit test catches it"
                else:
                    missed += 1
                    result += "   MISSED"
            path.write_text(clean)
            print(f"{name:<62}{origin:<9}{result}", flush=True)

    caught = len(bugs) - missed - by_unit_test
    print(f"\n{len(bugs)} bugs: {caught} caught by the simulator, {by_unit_test} by a unit test only, {missed} missed")
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())

# Bugs

This project was built with Claude Code.

Real defects found in `quorum`, in the order they were found. Every entry names
the mechanism, not the category, and names the thing that caught it.

The pattern worth noticing in §1 to §8: four were caught by the
linearizability checker, and four were bugs in the testing apparatus itself
rather than in the store. None of those eight was caught by reading the code. §9 to §14 came later, with the crash simulator
described in [EXPLAIN.md](../EXPLAIN.md). §9 was first spotted by reading the
snapshot code. §15 to §19 came from a review that read the code against the
simulator and looked for what the simulator could not see. §20 came from one
slow run of the demo in CI. §30 onward were found by review on 25 December 2026.

**A note on commit hashes.** `quorum` is committed one milestone at a time,
so a bug found while building a milestone and fixed before that milestone
landed does not have its own isolated fix diff — the fix is part of the
milestone commit. Where that is the case the entry says so and points at the earlier
commit where the defective code is still visible, so the claim is checkable
rather than something you have to take from the commit message. Bugs 4 through 7
have their own commits, because each was found after the code it broke had
already shipped.

---

## 1. The checker's own tied-timestamp false deadlock

**Symptom.** Histories that could be linearized by hand were reported as
non-linearizable. The checker would exhaust its search and return a violation
for a history where a valid ordering plainly existed. It was not rare — it
turned up as soon as the checker was run against a real cluster instead of
hand-written fixtures.

**Root cause.** The search picks the next operation to place by asking
`isMinimal`: is any unplaced operation forced by real time to come before this
one? The test for "forced before" was `ops[j].Return.Before(ops[i].Call)`,
which is correct, but the surrounding logic treated a *tie* as an ordering
constraint in both directions. Two operations whose `Call`/`Return` instants
landed on the exact same clock tick each looked forced to precede the other.
That is a cycle, and a cycle makes both branches of the search unreachable, so
the checker reported no linearization existed when one did. Ties are not
exotic: `time.Now()` on Windows has a coarse enough resolution that two fast
back-to-back operations routinely share an instant.

**How it was caught.** By disbelieving the tool. The checker was reporting
violations against a cluster whose other tests all passed, so either the store
had a deep bug or the checker did. A reported history was shrunk by hand until it
was two Gets and a Put, at which point the linearization was obvious by
inspection and the checker was clearly wrong. This is the reason the entry is
first: a checker that reports false violations is worse than no checker, because
the next real violation gets dismissed as another false one.

**Fix.** `c60b1fc` (`M6: the linearizability checker, and the read barrier it
forced`). Tied instants are treated as concurrent, so neither operation is
forced before the other. The checker was born and fixed inside this commit, so
there is no earlier commit containing the defect.

**Regression test.** `TestTiedTimestampsAreTreatedAsConcurrentNotACycle` in
`internal/checker/checker_test.go`. It builds two Gets that share a single
`[tie, tie]` instant and asserts the history is accepted.

---

## 2. `Server.Get` was a plain local read and went stale under partition

**Symptom.** Once the checker could be trusted, it immediately found genuine
violations against a live 3-node cluster: a `Get` returning a value, or
returning "not found", that no sequential execution could explain given the
writes that had already completed.

The violations only appeared once the fault window was widened. The first chaos
harness partitioned the cluster for less time than an election takes, which
meant the majority side never actually finished replacing the isolated leader,
and the hazard never had a chance to occur. The test looked like it was
exercising partitions and was not.

**Root cause.** `Server.Get` answered out of the local state machine:

```go
case req := <-s.getCh:
    if s.node.Role() != raft.Leader { ... }
    v, ok := s.fsm.Get(req.key)
    req.resp <- getResult{value: v, found: ok}
```

(still visible at `2ac73fc`, `internal/server/server.go`). Being leader is not
the same as *still* being leader. A node cut off from the majority does not
find out immediately — it keeps its role until it hears a higher term, which by
definition it cannot hear while partitioned. So it kept answering reads from a
state machine that was frozen at the moment of the partition, while the majority
elected a replacement and went on committing writes it never saw. Every one of
those reads was stale, and returning stale data is precisely what a
linearizable store must not do.

**How it was caught.** `TestLinearizabilityAcrossFaultInjectedSchedules` in
`internal/server/linearizability_test.go`, once the partition hold was
lengthened to 400ms — deliberately longer than the 100-200ms randomized
election timeout — so the isolated leader spent real time wrong. The checker
found it; no test was asserting anything about reads under partition,
and none had been planned.

**Fix.** `c60b1fc`. `Get` now proposes an empty entry through the normal
replication path and only answers once *that* entry has committed and applied.
A no-op can only commit with a real majority behind it, so a partitioned
leader's read barrier never commits and the read returns an error instead of a
wrong answer — the same fail-closed choice the design already made for writes.
`Get` also gained an explicit `err` return, so "did not answer" and "answered,
found nothing" stopped being conflatable; that conflation was what let the bad
reads look like valid history in the first place.

**Regression test.** `TestLinearizabilityAcrossFaultInjectedSchedules`
(`internal/server/linearizability_test.go`), which is the test that caught it,
now with the long hold as a permanent part of the harness. The checker-side
unit is `TestStaleReadIsDetected` in `internal/checker/checker_test.go`.

---

## 3. The pending map was keyed only by log index, and Raft reuses indices

**Symptom.** With the read barrier in place, a rarer violation remained: a
`Put` that returned success for a value that was not in the cluster afterwards,
and reads that returned a value with no relationship to when they were called.
Much less frequent than bug 2 — it needs a leadership change at a precise
moment — but a straightforwardly worse bug, because a write acknowledged and
then lost is the single failure a replicated store exists to prevent.

**Root cause.** The event loop tracked outstanding client calls in
`pending := map[uint64]chan proposeResult{}`, keyed on the log index the entry
was appended at (visible at `2ac73fc`, `internal/server/server.go`). When
`lastApplied` reached an index, whatever caller was parked there was resolved
as successful.

Log indices are not unique over time. If a leader appends an entry and loses
leadership before it commits, its uncommitted tail is truncated and overwritten
when it rejoins and hears from the real leader — and the same index is
subsequently reached again holding a completely different entry, from a
different term, belonging to nobody. The old code resolved the original caller
against that unrelated entry and reported `applied: true`. The caller's data
had been discarded.

Bug 2's fix is what made this reachable often enough to see: the read barrier
made every `Get` append an entry too, roughly doubling the number of pending
entries exposed to a truncation.

**How it was caught.** The same chaos test, `TestLinearizabilityAcrossFaultInjectedSchedules`,
after the read barrier landed. Reasoning did not find
this one either. The checker produced a history in which an acknowledged
write was invisible to a later read, and tracing which entry had actually
occupied that index at apply time was how the mechanism turned up.

**Fix.** `c60b1fc`. Pending entries became a struct carrying the term they were
proposed in, and a caller is only resolved as successful when the entry that
actually landed at that index still carries that term. A mismatch resolves as
failure, which is correct: from the caller's point of view "a different entry
ended up here" and "the server stopped" mean the same thing, namely that what
they submitted never took effect.

**Regression test.** `TestLinearizabilityAcrossFaultInjectedSchedules`. The
invariant is also documented at the definition of `pendingEntry` in
`internal/server/server.go`, at length, because the type is meaningless without
the reason it exists.

---

## 4. The chaos harness silently dropped timed-out writes, which is unsound

**Symptom.** While building M7, a heavily loaded full-suite run would
occasionally report a linearizability violation that did not reproduce — two of
them across a 25-schedule run. Intermittent, load-dependent, and gone on a
re-run. The tempting read is "flaky test, add a retry".

**Root cause.** The harness bounds each `Propose` with a 300ms timeout, because
`Propose` blocks until its entry commits and a call routed to a node that is
about to be partitioned away can legitimately never return. On timeout, the
harness dropped the operation from the recorded history entirely.

A write that timed out is not a write that did not happen. It is still sitting
in the cluster and may commit at any later point — which is the *normal* fate
of a proposal sent to a node that is being partitioned away, which is exactly
what a fault-injected run manufactures on purpose. Dropping it is unsound in
both directions:

- A slow write that lands after its client gave up makes a later read of that
  value look impossible. That produced the false violations being seen.
- A slow write that lands *on top of* another value can hide a real violation,
  because the history no longer contains the operation that would have exposed
  it.

The second direction is why this entry matters most. The visible
symptom was false positives, which are annoying. The invisible symptom was that
the checker's headline "0 violations found" was weaker than it claimed, because
some fraction of the histories being checked had had the inconvenient
operations removed from them.

**How it was caught.** By refusing to accept a flaky checker. The violation was
intermittent and could have been suppressed; instead the full history was printed
for a failing seed, and the missing write was found by comparing it against what the
cluster actually contained afterwards. The checker was right that the history it
was given was impossible. The history it was given was wrong.

**Fix.** `60d37d2` (`internal/checker: model operations whose outcome the
client never learned`). `checker.Op` gained an `InDoubt` flag — Jepsen's
`:info` case. An in-doubt operation is checked as *optional*: a linearization
may place it anywhere at or after its `Call`, or leave it out entirely, because
both are things that could really have happened. It never forces another
operation to follow it, since it has no return. The M6 harness now records a
timed-out `Put` as in-doubt rather than discarding it. A timed-out `Get` needs
no such record: a read changes nothing, so whether it happened is unobservable.

**Regression test.** Three tests in `internal/checker/checker_test.go`, one per
direction of the unsoundness plus the guard that keeps the relaxation honest:

- `TestInDoubtWriteCanExplainALaterRead` — the false-positive direction.
- `TestInDoubtWriteMayAlsoBeLeftOutEntirely` — an in-doubt write that never
  committed may be omitted.
- `TestInDoubtWriteCannotExplainAReadThatPrecededIt` — an in-doubt write may be
  placed at or after its `Call` and never before it, so "optional" cannot decay
  into "ignored" and start masking real violations.

The third one is the one that matters. Relaxing a checker to remove false
positives is easy to overdo, and an over-relaxed checker reports zero violations
for the wrong reason.

---

## 5. A second in-doubt path the harness treated as a definite failure

**Symptom.** The first run of the new randomized soak
(`internal/server/soak_test.go`) reported **eight linearizability violations
across 40 schedules** — the first violations any harness in this project had
reported since M6. Several histories contained a read of a value that no
recorded write had ever produced. The smallest, seed 50028, key `d`, ends:

```
client1: Put("d", "c1-i37-s50028")   [16:41:30.5667, 16:41:30.6933]
client2: Get("d") -> found=true value="c2-i37-s50028"   [16:41:30.9636, 16:41:30.9732]
client3: Put("d", "c3-i34-s50028")   [16:41:30.9738, 16:41:30.9875]
```

The `Get` returns `c2-i37-s50028`. Nowhere in the history is there a
`Put("d", "c2-i37-s50028")`. A read returned a value that, as far as the
recorded history was concerned, was never written.

**Root cause.** The harness, not the store. `Server.Propose` returns three
distinguishable outcomes and the harness collapsed them into two:

- `ok=true, err=nil` — committed and applied. Definitely happened.
- `ok=false, err=nil` — "I am not the leader." `Server.loop` rejects this
  *before appending anything*, so definitely nothing happened.
- `err != nil` — "proposal was not committed (this node lost leadership, or
  the server stopped, before it did)."

The third is **in doubt**, and the harness recorded nothing for it. The error
text is honest about the node's own knowledge but easy to misread as a
statement about the cluster: it says this node never observed the commit, not
that the entry failed to commit. When a server stops, `Server.loop`'s `stopCh`
case drains *every* pending entry with `applied=false`, whatever stage that
entry had reached. An entry already replicated to a majority is still going to
be committed by the surviving nodes. The stopping node just never finds out.

The soak crash-restarts a random node mid-traffic, so it hits that path
constantly, where the M6 harness — which only partitions — essentially never
did. That is why this survived until now.

**How it was caught.** By the soak itself, `TestLinearizabilitySoak`, on its
first real run. Which makes this the fourth bug on this page found by a
checker, and the second one found *in* the checking apparatus rather than in
the store.

It is worth being explicit that this is the same defect as §4 arriving through
a different door. §4 was "a write that timed out may still commit." This is "a
write that returned an error may still commit." The first was fixed and written up
as a lesson about modelling unknown outcomes, while the same hole stayed open
one branch of the same `switch` statement away.

**Fix.** `730daf3` (`A randomized soak, and the harness bug it found on its
first run`), which is the commit that introduced the soak and repaired the two
older harnesses in the same diff. All three chaos harnesses now record a Put
as in-doubt for *any* outcome that is not a definite success or a definite
"not the leader, nothing appended":

- `internal/server/soak_test.go` (the soak)
- `internal/server/linearizability_test.go` (the M6 harness)
- `internal/server/membership_test.go` (the M7 membership harness)

The last two had the same latent hole. Neither had reported a violation because
of it, which is precisely the reason to fix them: an unsound harness that is
currently passing is a harness whose passes mean less than they appear to.

Recording an in-doubt operation for the one sub-case that genuinely did not
happen (`server: stopped`, before the request ever entered the loop) is safe
and deliberate. "May or may not have happened" is a true statement about an
operation that definitely did not, and the checker is free to leave it out.

**Result.** All eight violations disappeared. Re-running the identical 40 seeds
after the fix: **9,639 operations, 0 violations.** The store was never wrong
here; the harness was.

**Regression test.** The `InDoubt` semantics are pinned by the three checker
unit tests listed in §4, and
`TestInDoubtWriteCannotExplainAReadThatPrecededIt` is the one that keeps this
class of fix honest — it proves in-doubt operations are still constrained to
their call time and cannot be used to explain away an arbitrary read. Without
that guard, "record more things as in-doubt" would be a way to make any
violation disappear, which would be a much worse bug than the one being fixed.

---

## 6. A test compared against a `Status` sample taken one commit too early

**Symptom.** `TestPartitionHealReconcilesOverRealNetwork` failed on every run,
CI included, from 18 Aug 2026 onwards:

```
old leader never reconciled: status={ID:3 Role:follower Term:2 Leader:1
LastIndex:4 Committed:4 Applied:4 ...} want role!=Leader, committed=3
```

Read it closely and the failure is the wrong shape for the bug it names. The
old leader had stepped down, adopted term 2, accepted node 1 as leader, and
applied all four entries. It had reconciled. The number it was being held to,
3, was the one that was wrong.

**Root cause.** The test, not the store. `Server.Status` returns a snapshot the
event loop publishes at the end of each iteration, and a proposal is resolved
in `applyCommitted` earlier in that same iteration. So `Propose` returns to its
caller before the loop reaches `publishStatus`, and a `Status` read on return
is a commit index behind. The test sampled `newLeader.Status().Committed` at
exactly that moment, got 3 rather than 4, then required the old leader to
converge to it. The old leader converged to the true value and overshot the
sample, forever.

**Why it appeared when it did.** The race was there from M5, when the assertion
was written, and did not lose once. Log compaction landed
`s.maybeCompact()` between `applyCommitted` and `publishStatus` (`c55f7a5`,
found by bisect), which widened the window between the two enough that the
sampling goroutine now loses every time. The snapshotting work did not break
anything; it made a latent test race deterministic, which is the more useful
of the two outcomes.

**Fix.** `c7f8464` (`Compare against a live commit index in the partition-heal
test, not a stale one`). Read the majority leader's commit index inside the wait
loop rather than sampling it once before healing. The assertion is unchanged in what it
demands: the old leader must step down and hold the same committed index as
the new leader. It just compares against a live value instead of a stale one.

**The cause underneath, fixed too.** `51632aa` (`Publish Status before resolving
a proposal, not after`). Repairing the assertion leaves the
footgun that produced it: any caller that proposes and then reads `Status`
expecting to see its own write had the same bug this test did, and after
compaction the gap is as wide as taking a snapshot. `applyCommitted` now
returns the resolvers rather than running them, and the loop runs them after
`publishStatus`, so a caller cannot wake to a `Status` older than the entry it
was waiting for. `TestStatusReflectsAProposalByTheTimeItReturns` proposes 50
entries and reads `Status` on each return; it fails at iteration 3 without the
reordering.

The trade-off rejected: publishing `Status` a second time, before resolving,
would have fixed the same thing while making every iteration pay for two
snapshots to serve a case that only matters when a proposal lands. Deferring
the resolvers costs one slice, and only on iterations that resolve something.

---

## 7. Two chaos harnesses walked away from the cluster during an election

**Symptom.** `TestLinearizabilityAcrossFaultInjectedSchedules` and
`TestLinearizabilityAcrossMembershipChanges` failed intermittently on CI, at
an assertion that says the harness is broken:

```
schedule recorded no operations at all; the chaos harness itself is broken
```

The run that failed on 19 Aug recorded **1511 operations where a healthy run
records 3000**, with three schedules recording none at all. It never fails on
this machine: 25 out of 25 schedules record the full 120 operations every time.

**Root cause.** The harness, and the assertion was pointing at the wrong half
of it. Each client made one pass over the three nodes and then consumed its
operation. During a leaderless window, which the partition these tests inject
creates on purpose, every node rejects a `Propose` or a `Get` *instantly* with
"not leader", and neither of those paths records anything: the proposal never
entered a log, so there is genuinely nothing to record. A client therefore
burns its entire budget of thirty operations in a few milliseconds and records
nothing at all. The cluster was fine. The harness stopped talking to it exactly
when it got interesting, which is the opposite of what a chaos test is for.

**Why it hid here.** It needs elections to be slow relative to the client, so
it wants a loaded machine. On four contended CI cores it lost about half the
operations in the run above; locally, elections settle well inside the client's
first pass and nothing is ever lost.

**The part that stings.** `soak_test.go` already fixed this, in M7, with a
comment describing the same mechanism and the same symptom ("three to five
schedules out of forty produced completely empty histories"). The fix was never
carried back to the two harnesses that predate it.

**Fix.** `6dc3675` (`Retry an operation until it reaches a leader, in both chaos
harnesses`). Both harnesses now retry an operation against the node list, with a
20ms backoff between passes, until it is recorded or an 8s deadline passes,
which is what `soak_test.go` does and what a real client does. Operations that
give up are counted and logged rather than passing silently. With the same
seeds, both harnesses now record their full history under a CPU load generator
that starves the machine: 3018 and 2401 operations, against 1511 for the
failing CI run.

The assertion also no longer blames the harness. An empty history now means
what it says: no client reached a leader in eight seconds.

**What it taught me.** A fix to one harness is not a fix to the class. These
three harnesses share a shape and were repaired one at a time, so the oldest
two kept a defect the newest one had a written-up comment about.

---

## 8. Four `internal/server` tests lose the leader under the nightly's repeat

**Status: the fix held for the four tests it named, and the class is wider than
those four.** `7fcae31` fixed what it fixed and nothing in it is wrong. The
defect was in what the tests assume, not in the store. The nightly record since
is at the bottom of this entry, along with the three further tests it caught,
which were the same assumption in tests nobody had looked at yet.

**Symptom.** The nightly's third job, `full suite, repeated`, which runs
`go test ./... -race -count=5 -timeout 25m`, fails in `internal/server`. Four
tests, and every one of them is about leadership:

```
snapshot_test.go:276  ChangeMembership: raft: not the leader
snapshot_test.go:91   Propose 0:  ok=false err=<nil>
learner_test.go:67    Propose 11: ok=false err=server: proposal was not committed
                                  (this node lost leadership, or the server
                                  stopped, before it did)
learner_test.go:109   Propose 16: ok=false err=server: proposal was not committed
                                  (this node lost leadership, or the server
                                  stopped, before it did)
```

They fail *fast* — 0.35s to 0.58s — so nothing is timing out. The leader is
being lost early, and the tests assume it will still be there.

**The `<nil>` error is not a dropped one.** `snapshot_test.go:91` reports
`ok=false` with no error, which looks like a missing error until you read the
path. `Propose` has three outcomes, and the one at `server.go:554` fires when
the node is not the leader as the batch is drained:

```go
if s.node.Role() != raft.Leader {
    lead := s.node.Lead()
    for _, r := range batch {
        r.resp <- proposeResult{leader: lead}   // applied=false, err=nil
    }
    continue
}
```

That is the documented contract — *"rejected because this node is not currently
the leader (in which case leaderHint, if nonzero, names who is)"* — and it
answers with a hint rather than an error on purpose. So all four failures are
one phenomenon, not three plus an oddity: the leader changed. Three of them
noticed after their entry was appended and lost, and this one noticed before it
was ever proposed.

What the test does with that is its own assumption. `snapshot_test.go:91` treats
`!ok` as fatal without consulting `leaderHint`, which is reasonable only while
the leader is guaranteed stable for four hundred writes.

**Frequency.** Five of the last seven nightlies: 18, 19, 21, 22 and 23 August
red; 17 and 20 August green. The push CI is green throughout, because it runs
`-count=1` rather than `-count=5`.

**It is not the history rewrite.** The nightly of 22 August failed at `e1f6e8a`,
which is the pre-rewrite head. It was already failing before the repository's
commits were rewritten.

**Not reproduced locally.** At `5d2622d`, `go test ./internal/server -race
-count=5 -timeout 25m` passes with zero failures, both at this machine's sixteen
logical cores and pinned to `GOMAXPROCS=2` to approximate the runner. 148s and
147s respectively. Constraining core count is not sufficient to provoke it, so
whatever the runner does to these tests is not simply having fewer CPUs.

**How it relates to [#7](#7-two-chaos-harnesses-walked-away-from-the-cluster-during-an-election).**
Same family, different mechanism, and there is no reason to assume they share a cause. #7
was the *harness* giving up while the cluster was fine. Here the cluster itself
reports losing leadership, and the tests that notice are the ones covering the
three features most recently added to `internal/server`: compaction, learners,
and growing the cluster. The obvious hypothesis is that the new work made
elections less stable inside the windows these tests assume, but that is a
hypothesis and nothing here tests it.

**How it should not be fixed.** Not by widening the windows. #7 was repaired by
making the client behave like a real client, retrying until it reached a leader,
rather than by giving the assertion more room; the assertion was the valuable
part. The same applies here: if these tests are asserting on a stable leader and
the leader is genuinely less stable now, the answer is either to reduce what the
new features cost an election or to make the tests tolerate a re-election
honestly — not to raise a timeout until the failure stops appearing.

**Fix.** `7fcae31`. Three of the four held a single leader handle across a loop
of 20, 50 or 400 writes; the fourth retried a membership change but only past
`ErrLeaderNotReady`, so `ErrNotLeader` went straight to `t.Fatalf`. All four now
put each write through whichever node leads at that moment, via a
`putThroughLeader` helper, and the membership change re-resolves the leader on
every pass — asking a node that is staying, since the one being dropped must not
propose its own removal. The three that follow their writes with `AddLearner`,
`AddNode` or `Status` re-resolve first, because the writes may have outlived the
term they started in.

No deadline was widened and no assertion was weakened, which was the whole
constraint: these tests are about compaction, learners and cluster growth, and a
re-election is a thing they should survive rather than a thing they should
notice. It is the same repair
[#7](#7-two-chaos-harnesses-walked-away-from-the-cluster-during-an-election) made
to the chaos harnesses, and the third time in this file a test has been found
asserting on its environment rather than on the store.

Retrying is only sound because every command in these four is an idempotent put.
A lost-leadership error leaves a proposal in doubt rather than refused (§4, §5),
so a retry can apply it twice, and the helper's comment says so — the same
reasoning applied to a non-idempotent command would reintroduce the bug §4
exists to record.

**What it is verified against, and what it is not.** A scratch test, not kept,
stopped the leader part-way through sixty writes: the old pattern fails at the
write where the leader goes away, the helper completes all sixty. So the
mechanism works. That is a harsher event than the runner produces — `server:
stopped` rather than an election moving under load — so it demonstrates the
mechanism and not the trigger. The failure was never reproduced on this machine
at all: sixteen cores, `GOMAXPROCS=2` and `GOMAXPROCS=1`, all clean at
`-race -count=5`. Only the nightly can confirm the fix.

**The nightly since, and what it caught.** Read on 2026-09-01, all at
`1f1ee0e`: 24 August red, then eight consecutive greens from the 25th to the
31st, then 1 September red. So the four tests `7fcae31` repaired have not failed
again — and three others have, with the same sentence in the log:

```
snapshot_test.go:106         Get after compaction: found=false len=0
                             err=server: not currently the leader
fault_injection_test.go:57   Propose(before): ok=false err=server: proposal was
                             not committed (this node lost leadership …)
status_freshness_test.go:23  Propose 32: ok=false err=server: proposal was not
                             committed (this node lost leadership …)
```

That is one phenomenon in three places, and it is this entry's phenomenon: a
test holding the handle it opened with across an election. What is new is only
where it turned up, because `7fcae31` converted the four tests that were failing
rather than every test that could.

- **`TestLogStopsGrowingOnceCompactionIsOn`** already put its four hundred
  writes through `putThroughLeader`, and then read the result back through the
  handle it opened with. `Get` is served by the leader, so the read asserts no
  election happened across four hundred writes — which is exactly what the
  writes above it had stopped asserting. It now re-resolves the leader for the
  status and the log-size check, and reads through a new `getThroughLeader`,
  the read half of the same helper.
- **`TestStatusReflectsAProposalByTheTimeItReturns`** cannot use
  `putThroughLeader`, because its claim is about one node: the node that
  accepted the proposal must already show it. So the loop resolves the leader
  each iteration, reads its index, proposes through it, and asks that same node.
  A proposal that loses leadership is retried rather than fatal — bounded at
  twenty, so a cluster that cannot hold a leader fails the test instead of
  running until the suite's timeout kills it with no explanation.
- **The two partition tests** each committed a baseline value through the handle
  from `awaitLeader` immediately after the cluster elected, when a first term is
  at its shortest. Both now write through whoever leads and re-resolve
  afterwards, because the node they isolate has to be the one leading *now*.

No deadline widened, no assertion weakened, and the same soundness argument as
before: every one of these is an idempotent put, and a lost-leadership error
leaves a proposal in doubt (§4, §5) rather than refused.

**What that leaves.** Every remaining `leader.Propose` in `internal/server`'s
tests is the same shape and has not failed, so nothing was changed there: the
three above were converted because the nightly named them, not because a sweep
found them. If a fourth turns up, it is this entry again rather than a new one.
The underlying question this entry raised is still open and still worth asking —
whether compaction and learners made elections genuinely less stable, or whether
the runner is simply loaded — and none of this test work answers it.

---

## 9. A follower claimed entries it had never checked

A follower's reply says "my log matches yours up to here", and the leader counts
that toward a majority. After a snapshot, three paths answered with the
follower's *last* index: installing a snapshot, being sent one it already had,
and receiving an old AppendEntries from below the snapshot. A follower can hold
leftover entries from a dead leader after the point that was checked. The leader
then counted copies that did not exist and could commit a write that only it
held. The third path also let the follower commit and apply the leftovers, so two
nodes applied different entries at one index.

Spotted by reading the snapshot code, then reached by the crash simulator as a
state machine safety violation and a history that was not linearizable. It is
rare: it needs a stale tail, a snapshot sent out of turn and then a commit.

**Fix:** a reply claims only what that message showed to match, or what is
already committed. Pinned by `internal/raft/repair_test.go`.

## 10. A power cut between saving a snapshot and rewriting the log

Installing a snapshot saves it, then rewrites the log. Losing power between the
two left the new snapshot beside the old log. On restart, entries past the
snapshot's index were kept even when the log disagreed with the snapshot at that
index, so the node held a log whose terms went *down*, and appended after it.

Found by the simulator's log check.

**Fix:** startup drops a log that contradicts the snapshot and finishes the
rewrite before the node runs.

## 11. Requests that were never answered

A caller of `put` or `get` waits for its log index to apply. Two paths lost the
caller. A leader's snapshot moved the applied index past it without applying
anything there. And a node that lost leadership and won it back could append at
the same index again, replacing the first caller in the map. Both calls blocked
until the node stopped.

**Fix:** both are now told the outcome is unknown. The first fix for the second
path answered the old caller only when its index was reused. §15 is what that
missed, and its fix covers this path too.

Put back, the crash simulator reports the skipped request in 247 of 5,000
schedules. Counts here and below are from `tools/planted_bugs.py --seeds 5000`
in CI on 24 December 2026.

## 12. A removed node with the longest log would not campaign

A node applies a configuration when the entry is appended. So a node being
removed stopped campaigning at once, even while the removal was uncommitted and
could still be needed. If it held the longest log and the remaining voters
needed it for the old majority, it would not stand and would not vote for a
shorter log. Nothing could be elected again.

**Fix:** it may campaign until the removal commits, and the leader tells it when
it has.

Put back, the crash simulator reports it in 23 of 5,000 schedules.

## 13. A newer candidate was ignored by a node with an old configuration

Vote requests from non-voters were dropped, so that a removed node cannot disturb
the cluster. A node far behind could hold a configuration from before the
candidate was added back, and drop its request. If that node's vote was needed,
nothing could be elected again.

**Fix:** a request from a non-voter is answered when the candidate's log is newer
than our own.

Put back, the crash simulator reports it in 3 of 5,000 schedules.

## 14. A new log file's name was not made durable

The log was created and fsynced, but its directory never was. POSIX allows a
power cut to then lose the file, and with it the node's vote and entries. ext4 in
its default mode usually commits the name with the first fsync, so this may not
happen there.

**Fix:** fsync the directory when the log is opened.

Put back, the crash simulator reported it in 1,908 of 5,000 schedules. Since §38 it no longer
does: on its first start a node saves its disk's number by renaming a new log into place, and that
makes the name durable too. A unit test catches it now.

## 15. A discarded write kept its caller waiting for ever

A leader takes writes, loses leadership, and a new leader overwrites them. The
callers were answered only when the log reached their index again. If nobody
wrote anything else, it never did. A leader that removed itself had the same
problem: nobody tells it what commits after it has left.

This hung `TestBatchedProposalsGetDistinctIndicesInOrder` in CI on 23 December.
The goroutine dump shows 61 of its 64 writers waiting inside `Propose` for nine
minutes while all three nodes sat idle. The log does not show the election
itself. A change of leader is the one path found that leaves callers like this,
and a scripted test reproduces it: 3 of 4 discarded writes were never answered.

The crash simulator should have found this and could not. After healing the
faults it wrote filler entries until the log had passed every index ever used,
and those entries answered the callers by accident. With the filler removed, 113
of 20,000 schedules reported a request that was never answered.

**Fix:** a caller is told the outcome is unknown as soon as its entry is no
longer in this node's log, or this node has left the cluster. Pinned by
`internal/server/abandoned_test.go`. The CI test assumed the leader never
changes. It now runs the round again if it does.

## 16. A late rejection from a removed node was answered from an impossible index

A leader keeps a next index for each member. A rejection from a node it does not
track found none, and the next append started at index 2^64 - 1. The node rejects
that as well, and the two repeat it for the rest of the term. No data is at
risk; it wastes both nodes' time. An earlier fix covered only the message that
tells a node it was removed.

Found by reading the code. The simulator does not check for wasted messages.

**Fix:** every append gets a real starting index, whoever it goes to. Pinned by
`internal/raft/repair_test.go`.

## 17. Directory fsync errors were ignored, and the data directory was not synced

The code that makes a file name durable (§14) returned success when the fsync
failed, on every system, because Windows cannot do it. A node could then promise
something that a power cut would take back. Also, `quorum serve` created its data
directory without syncing the directory above it, so a power cut could remove the
new directory with everything in it.

Found by reading the code. The simulator replaces this layer, so it cannot see it.

**Fix:** a failure is an error everywhere except Windows, and the node stops.
A new data directory is synced one level at a time. Pinned by
`internal/storage/fs_test.go`.

## 18. Recovery trusted writes that were never fsynced

If only the process dies, the operating system keeps what it had written, synced
or not. A restarted node read back an entry or a vote that no fsync covered,
treated it as saved, and answered on the strength of it. A power cut after that
could take it away. The node had then acknowledged an entry it no longer held, or
could vote twice in one term.

Found by reading the code. In a scripted test the acknowledged entry was lost in
18 of 20 runs and the vote in 19 of 20. The simulator missed it because it only
cut power. Now some crashes kill only the process.

**Fix:** recovery fsyncs the log before it returns. Pinned by
`internal/server/process_crash_test.go`.

Put back, the crash simulator reports it in 45 of 5,000 schedules.

**Not fixed:** an fsync that *fails*. The node stops, but the kernel may drop the
data and report the next fsync, the one in recovery, as fine.

## 19. One malformed command stopped the whole cluster

The leader logged whatever bytes a client sent. If they were not a valid command,
applying the entry stopped the node. The entry was committed, so it stopped every
node, and did so again after each restart. The command line never sends such
bytes, but anything that can reach the port could.

Found by reading the code. The simulator only sends valid commands.

**Fix:** `Propose` refuses a malformed command before it enters the log, and the
peer port no longer accepts proposals, which would go around that check. A bad
entry already in a log is skipped. Only its bytes decide that, so every node
skips the same ones. All nodes need this version: an older one still stops.
Pinned by `internal/server/malformed_test.go`.

## 20. Writes waited for the next heartbeat

With snapshots on, a write could wait up to a heartbeat (200 ms by default) while
every node sat idle. Two mistakes in the leader together:

- **An old acknowledgement took back a newer one.** The transport sends each
  message on its own goroutine, so they overtake each other. The leader stored
  whatever arrived last. If it had compacted its log in the meantime, the follower
  suddenly looked too far behind, and got a snapshot where it needed new entries.
- **Nothing sent those entries afterwards.** The follower acknowledged the
  snapshot, and the leader recorded that and did nothing until the heartbeat. It
  also sent a new copy of the snapshot for every write in between.

No wrong answer was possible, only a slow one, which is why the checkers were
silent. Found by tracing every message on CI runners. In the same traces most
stalls were a slow disk, not this: see [BENCHMARKS.md](BENCHMARKS.md#writes-that-stopped-for-200-ms).

**Fix:** an acknowledgement never moves a follower back within a term. One snapshot
is sent at a time, and its acknowledgement releases what was held back. A node that
rejoins the cluster starts from zero, since it may have an empty disk. Pinned by
`internal/raft/stall_test.go`, which never ticks the clock, so no heartbeat can hide
the bug. All four tests in it fail on the old code.

## 21. Repairing a long conflicting log could outlast the leader

When a follower's log disagreed with the leader's, the leader stepped back one
entry per round trip if the follower's log was the longer one. In one simulated
schedule (seed 49400 of a 200,000 run) a healed cluster of five elected nobody for
long enough to repair about 60 such entries. Two nodes with an old configuration
kept starting elections, and each new leader was replaced before it was done.
Nothing was lost, but the cluster served no requests for the 1,500 ticks the
simulator waits.

The weakness is older than this run. New read traffic in the simulator changed
every schedule, and one of the new ones reached it.

**Fix:** the follower's rejection now names the term it holds at the conflict, and
where the term before it ends. The leader continues from its own last entry of that
term, or from there if it has none. The first version of this fix sent only the second part,
so three wrong entries at the end of a long term cost the whole term, or a snapshot.
Review caught that. It also caught that a late rejection could move a follower back
below what it had confirmed; it is now ignored. A voter whose disk was wiped has to
leave the cluster and join again under a new id. Pinned by `internal/raft/repair_test.go`.
§27 later stopped nodes from starting elections for nothing.

## 22. A read error at startup deleted the log

Recovery reads records until the first one that is cut short, and truncates the
file there. It treated a read error the same way. One failed read while a node
started cost it every entry and vote after that point, and it carried on.

**Fix:** a read error stops the start. Pinned by
`TestReadErrorDuringRecoveryKeepsTheLog`.

## 23. A failed fsync could be followed by one that lies

After a failed fsync Linux may drop the bytes, still show them to a reader, and
report the next fsync of the file as fine. A node that stopped at the failed fsync
and started again read its log back, synced it (§18), and stood by entries and
votes that were not on disk. A power cut then lost them.

**Fix:** recovery writes every record back over itself and syncs that, which makes the
system write the bytes again. (§36 replaced this with a new file.) The first version wrote a new file and renamed it.
Review caught two faults in that: a node could not start on a disk without room for a
second copy, and on Windows, where a directory cannot be synced, a power cut could
take the renamed file with everything written since.
Tested against a model of that behavior, not a real failing disk.

## 24. A snapshot slower than an election timeout never arrived

The leader sent a follower nothing else while a snapshot was on its way. The
follower heard nothing, started an election, and then refused the snapshot because
its term was old. The next one went the same way, and each election also deposed
the leader. Over a real connection that needed two seconds for the state, with
elections after 100 to 200 ms: 135 elections in 20 seconds, and no snapshot.

**Fix:** heartbeats continue during a snapshot, and snapshots have a connection of
their own so that heartbeats do not wait behind them. Pinned by
`internal/server/slow_link_test.go`.

## 25. A peer that stopped answering collected messages without limit

Every message waits in its own goroutine for an answer. A paused peer answers none,
so the leader kept all of them. Messages sent at once to a new peer also opened a
connection each, and all but one of those were never closed.

**Fix:** at most 256 unanswered messages per peer, one connection, and a timeout.

## 26. A long log over a slow link never arrived

§24 with log compaction off, which is the default. A node that was far behind was
sent every entry it lacked in one message, again on each heartbeat and each write.
Behind that queue it heard no heartbeat in time, so it started elections, and the
entries arrived with an old term. With 4 MB to catch up on, a link that needs two
seconds for it and clients writing: 134 elections in 20 seconds, and nothing
applied.

**Fix:** a message holds at most 1 MB of entries, or a single larger one. While a
message of over 64 KB is on its way, or one that was cut short, that follower gets
heartbeats only, and an answer that reaches its end brings the next piece. Large messages use the
connection snapshots have, and a second copy of one still on its way is dropped.
Smaller messages go as before. The answer to a heartbeat also used to send the
leader back to the start of a follower's log; it no longer moves it backwards.
Pinned by `internal/raft/pieces_test.go` and `internal/server/slow_link_test.go`.

Sending pieces brought out a second problem, in about 1 of 2,000 simulated schedules
with tiny messages. A leader sent nothing to a node being removed, although such a
node may campaign until its removal commits. Two of them with different long logs
took turns leading, each undoing what the other had sent, for as long as the
simulator ran. The leader now keeps sending to them until the removal commits.

Review found three more faults in the first version, all about answers that cross
with something else:

- A follower that restarted with a conflicting tail stayed behind for ever. After a
  restart it knows less to be committed, so where it asked to continue was below what
  it had confirmed, and the leader took that for an old message. The simulator had
  missed this.
- Every write repeats a question the follower has not answered yet, and every refusal
  brought another piece. Over a link of 2 MB/s with 40 ms delay, 4 MB took 6.4 to 6.8
  seconds and 11 MB. It now takes 2.6 to 3.0 seconds and 4 to 5 MB (three runs each).
- When a piece was sent again with more in it and the transport dropped that copy, the
  next piece waited for a heartbeat.

A rejection now names the index it refuses, and the leader ignores one that is not
about its latest question. Nodes from before this do not name it, and are treated as
before in that respect.

## 27. One bad link could stop the cluster, or depose its leader for nothing

**A leader that could send and not receive stopped everything.** Its heartbeats kept
the others from starting an election, and it never heard the answers it needed to
commit. No write succeeded for as long as the link stayed that way.

**A node that had been cut off deposed the leader when it came back.** Alone, it had
started election after election, each in a higher term. The first message with that
term made the leader step down, and the returning node then lost the election.

**Fix:** check-quorum for the first and pre-vote for the second. Each needs the other;
[DECISIONS.md](DECISIONS.md) §10 says what they cost, with numbers. Pinned by
`internal/raft/quorum_test.go`.

The first version of check-quorum had a bug of its own. The voters that a membership
change adds count at once, and the check could come a tick later, before they had
answered anything. The leader then stepped down in the middle of the change. A test in
`internal/testsim` that was already there caught it. The check now starts over when the
configuration changes.

## 28. On Windows, a compaction was never made durable

A compaction and a snapshot each write a new file and rename it into place. The
rename counts only once the directory is synced, and Windows cannot do that, so
there the sync did nothing (§17). A power cut could bring the old log back without
the entries acknowledged since, or keep the shortened log and lose the snapshot
that replaced the rest.

Found in review. On the simulated disk, with a directory sync that does nothing,
144 of 200 runs lost an acknowledged entry or the snapshot.

**Fix:** on Windows the rename asks for `MOVEFILE_WRITE_THROUGH`, which Microsoft
documents as not returning until the file is moved on the disk (its explicit
flush guarantee is stated only for a move done as copy and delete). With a rename that
keeps that promise, 0 of 200 runs lose anything. Pinned by
`internal/server/rename_test.go`, and by `internal/storage/rename_windows_test.go`,
which checks on Windows that the flag is passed.

**Not covered:** the name of a new file or data directory on Windows, which still
has only what NTFS gives it. The promise itself was not tested: no real machine lost
power, and a drive that lies about its cache can break it.

## 29. A node removed while it was cut off never learned of it

The leader tells a removed node once that its removal committed. If that message was
lost, nothing was sent again, and the others ignore what the node asks. It kept asking
for votes for ever, and a request that was waiting on it was never answered. A removed
node that restarted was in the same state, because the commit index is not on disk. No
data was at risk, and the cluster was not disturbed.

The README listed this as a limit. The crash simulator allowed it: it does not count a
request that waits on a removed node that was never told. With that exception taken out,
6 of 20,000 schedules had one before the fix, and 0 after.

**Fix:** when a node that is no longer a member asks the leader for a pre-vote, the leader
sends it an ordinary append, or a snapshot if the log was compacted. It gets no vote, and
its answers count toward no majority. The leader stays silent while a membership change is
in flight, and toward a node in a newer term. That node would refuse the append, and the
refusal would depose the leader. Pinned by `internal/raft/removed_test.go` and
`internal/server/abandoned_test.go`.

**Not covered:** a node that cannot reach the leader, or does not know it because it was
added later; one in a newer term than the leader; one from before pre-vote; and one
that was still a learner in the last configuration it heard of, which never asks. A
node whose last configuration lists the current leader as a learner never asks it
either. A removed node that was wiped and restarted under its old id is not told,
which the README already forbids.

Two side effects. The leader answers any node that is not a member, so a new node
started with itself in `-voters` can receive the log before it is added. Adding it
afterwards works. A removed node can also stop on the joint entry of a later change,
and `Status` then keeps showing a joint configuration.

## 30. The checker accepted an empty read of a value that was not empty

A put of "a" returns, and a later read finds the key with an empty value. No single copy of
the data can answer that. The checker said it was fine: a read whose value was nil matched
anything, as if nobody had recorded the value. But nil is also what a read of an empty value
can return, so a store that lost a value and kept its key would have passed. `lincheck` had
the same line.

This is a bug in the evidence, so every "0 violations" from before it was a little weaker
than it said.

Found by review on 25 December 2026.

**Fix:** the value always has to match. Pinned by `TestEmptyReadOfANonEmptyValueIsRejected`
in `internal/checker` and `TestEmptyReadOfANonEmptyValueIsAViolation` in `lincheck`.

Run again with the fixed checker, on a laptop on the same day, 0 violations in all of them:

- Every test in `internal/server` named `TestLinearizability...` except the soak: 25
  schedules with faults (3,000 operations), 15 with membership changes (2,400), 10 with
  compaction (1,200) and 40 with a crash during a membership change (6,400).
- The soak with the nightly's seeds, under `-race`: 199 of 200 schedules, 47,854
  operations. The other one, seed 70083, could not start because another program on the
  laptop held its port. It passed when run on other ports.
- The crash simulator: 200,000 schedules of the main kind, 20,000 each with failing disk
  operations, with seven machines and with both, and 5,000 with small messages.

The results of other systems in `lincheck/RESULTS-*.md` were not run again. From reading the
code, they are not affected: the four adapters return an empty slice and not nil for a key
that exists.

## 31. A second node on the same data directory cut the live log

`quorum serve` opened and recovered the log before it tried to listen. Started twice by
mistake, the second process failed because the port was taken, but by then it had cut off
whatever the first was in the middle of writing. The first finished its write past the cut
and acknowledged it, and the next start could not read it. With another port the second
process kept running, and both wrote to one file.

Found by review on 25 December 2026.

**Fix:** before anything else is opened, the node takes an exclusive lock on a file beside
the log, `node-1.log.lock`. A second start fails at once and names the file. The system
releases the lock when the process ends, also after a crash, so the file can stay. Pinned
by `internal/storage/lock_test.go`, which CI also runs on Windows.

**Not covered:** the lock is per node id, since each id has a log of its own. It is
advisory on Linux and macOS, so a program that does not ask for it can still write to the
log. A network file system may not honour it between machines.

## 32. The command line stored half of a value and said ok

`quorum put -key hello world` stored an empty value, and `quorum put -key h -value hello big
world` stored "hello". Both printed `ok`. The flag package stops at the first argument that
is not a flag, and nobody looked at what was left. A missing `-value` was the same as an
empty one.

Found by review on 25 December 2026.

**Fix:** every subcommand refuses leftover arguments, and `put` needs `-value`. An explicit
`-value ""` still stores an empty value. Pinned by `TestLeftoverArgumentsAreRejected` and
`TestPutNeedsAValue` in `cmd/quorum/main_test.go`.

## 33. A membership change to unknown nodes stopped the cluster for good

`quorum members -voters=4,5,6` on a cluster of nodes 1, 2 and 3, started without
addresses for 4, 5 and 6, was accepted. The joint configuration counts as soon as it is
in the log, and it needs a majority of 4, 5 and 6, which no message can reach. It never
committed. No write did after it, and neither could a change back.

Found by review on 25 December 2026.

**Fix:** the leader refuses a voter that is not in its own address list, and names the
node. Pinned by `TestVotersWithoutAnAddressAreRejected` in
`internal/server/membership_test.go`.

**Not covered:** nodes that have an address and are not running. A change to a set in
which a majority is down still stops the cluster until they start. The leader also cannot
check the address lists of the other nodes.

## 34. One damaged byte dropped the rest of the log without a word

Recovery stops at the first record that is short or fails its checksum, and cuts the
file there. After a crash that is the end of the last write. A flipped byte near the
start of the log looks the same, and there it took every later record along. The node
started as if nothing had happened, and the bytes were gone.

Found by review on 25 December 2026.

**Fix:** the node still starts, but it logs a warning with the number of bytes it cut, and
first saves them in a file beside the log, `node-1.log.cut-<offset>-<checksum>`. If they
cannot be saved, for example on a full disk, the warning says so and the node starts
anyway, because a crash in the middle of a write must not stop a restart. Pinned by
`internal/storage/cut_test.go`. (§37 goes further: with a later write behind the damage, the
node no longer starts.)

**Not covered:** the node starts without the entries it lost, and has forgotten any vote
recorded among them. If a majority needs what it once acknowledged, committed data can be
lost. A crash can only leave part of the last write to cut. A warning about more than that
means the file was damaged: stop that node and bring it back under a new id with an empty
disk. Nothing deletes the saved files.

## 35. One dead connection kept a follower behind for ever

Large messages have a connection of their own (§24). A connection can go dead without
being closed, when a NAT or firewall forgets it. Small messages had a timeout for that
(§25) and large ones had none, because they may take long just to send. A second copy of a
large message still on its way is dropped (§26), so the leader waited for the first one,
sent nothing in its place, and the follower got heartbeats and no entries. In the test it
was still behind after 60 seconds. With the other follower down as well, nothing committed.

Found by review on 25 December 2026.

**Fix:** a large message gets 10 seconds, plus the time that the data waiting on its
connection needs at 64 KB/s. Then that connection is closed, and the next heartbeat sends the
message again over a new one. Pinned by `internal/server/stuck_connection_test.go` and
`internal/transport/transport_test.go`, which use a shorter timeout.

**Not covered:** a dead connection is noticed late when the message is large: after about 26
seconds for 1 MB, and 27 minutes for a snapshot of 100 MB. On a link slower than 64 KB/s a
large snapshot is given up before it has arrived, every time.

## 36. A power cut during a restart could damage old entries

A start writes the whole log again before it trusts it (§18, §23). It wrote it over
itself. Some drives destroy the sector they are writing when the power goes. So a power cut
during a start could destroy entries that had been safe on the disk for a long time.
Recovery then cut the log there and lost everything after it too.

Known since 24 December 2026. The simulated disk can now destroy one sector that it was
writing. With that, a power cut before the final fsync of a start lost acknowledged
entries in 50 of 50 runs.

**Fix:** recovery writes the records to a new file, syncs it, and renames it over the
log. The old log is not touched before the new one is complete. In the same test, with the
power cut at every disk operation of a start, 0 of 300 runs lose an entry. Pinned by
`internal/server/ruined_sector_test.go`.

An earlier version of the fix for §23 also used a new file, and was dropped for two
reasons. Without room for a second copy the node could not start. Now it falls back to
writing in place and logs a warning. And on Windows the rename was not durable. Since §28
it is asked to be.

**Not covered:**

- A start on a disk without room for a second copy still writes in place. If a power cut
  damages the log then, the next start can lose entries or refuse (§37).
- The drive is a model. No real drive was tested.

This fix left a normal write open: a new entry went right behind the last one, often into the
same sector, and could take that one with it. §39 closes that.

## 37. Damage in the middle of a log dropped every entry after it

After §34 a node with a damaged byte in the middle of its log still started without the
entries behind it, acknowledged ones too. It only said so. Recovery could not tell
damage from a crash in the middle of the last write, which is normal and must not stop a
start.

In a log of ten entries, each synced before the next, changing any one byte of the first nine
made the node start with entries missing: 315 of 315 bytes tried.

**Fix:** a write starts only after everything before it was synced. So if a later write
follows a damaged record, that record was once whole on the disk, and no crash did this,
except a power cut during an in-place start (§36). The node then refuses to start either
way, names the byte, and leaves the log as it was. To see where a
write starts, the first entry of each write now has its own record type, 5. One write
can hold many entries, and a power cut may keep the last of them and lose the first. That
still counts as a torn write, and the node starts. The simulated disk now does this too.
Pinned by `internal/storage/cut_test.go`, which damages every byte of the records before the last write.

**What to do with such a node:** restore the file, or replace the node by one with a new id and an
empty disk. Cutting the file at the named byte makes it start without the entries it lost.
That can lose committed data. If the cut also removes the number of the node's disk (§38), the
node gets a new number, and it stops as soon as a node that knows the old one tells it. In a new
data directory the number is at the start of the log. In one from before §38 it comes after the old
entries, until the log is next compacted.

**Old data directories** open as before. **Going back** to an older version does not work once
the new one has written an entry: the old one stops with "unknown record type 5". Since §38
one start of the new version is enough for that, and the type is 6.

**Not covered:**

- Damage in the last write. It looks like a crash, so it is cut, with the warning and the
  saved bytes of §34. That write may have been acknowledged.
- A log written by an older version that ends in several writes of entries only. Damage there is
  still cut, until the new version has written once.
- If a torn write holds a value that itself contains the bytes of a whole log record, the
  node may refuse to start when it could have.
- The node does not fetch what it lost from the others.

## 38. A node with an empty disk under its old id could overwrite committed entries

A node that lost its disk and came back under its old id had forgotten its votes and its
entries, and the others still counted it as before. Take three nodes. Node 3 is cut off,
nodes 1 and 2 commit a write, and node 2 gets an empty disk. If node 1 is now cut off, nodes 2
and 3 are a majority, and neither has the write. They elected a leader and put something else in its
place. The same could happen when a removed node was wiped and started to join again.

Known since 24 December 2026, with a test that was skipped because the code could not check for it.

**Fix:** when a node first starts on a disk, it gives the disk a random number and
keeps it in the log. Every message carries the numbers its sender knows, for all nodes. A
node saves the first number it hears for each id. After that it ignores messages from
that id with another number, or with none. A node that is told its own id belongs to
another disk stops with an error. The old directory or a new id fixes it.

Pinned by `internal/server/wiped_disk_test.go`. `TestSimWipedDisks` also takes a disk away in
the middle of random crashes and partitions. Of 3,000 schedules, 126 reported a violation with the
check switched off, and 0 with it.

**What changes for a user:** replacing a disk and starting the node again under its old id used
to work most of the time. Now the node stops. It needs a new id, which the other nodes must have in
their address list. Data directories from before open as they are and get their number on
the next start. An older version cannot open a log once this version has written to it: it stops with
"unknown record type 6".

**Not covered:**

- If the wiped node hears from a node that never heard of the old disk before it hears from one
  that did, it looks like a node that starts for the first time, and the write above can still be
  lost. Keeping a node that knew the old disk up does not prevent it. Example with none in reach:
  node 3 was cut off since its own first start. `TestReplacedDiskNobodyInReachKnew` shows that
  case, with `-quorum.open`.
- Nodes that run an older version neither send nor check the numbers. The protection is
  complete only when all nodes run this version and have heard from the leader once.
- Saving a number writes the log to a new file, as a start does (§36), so a power cut then
  costs nothing. Without room for a second copy the number is appended, like any other write (§39).
- A data directory put back from an old backup has the right number and old contents. That is not
  noticed.
- If a wiped node reaches a node that never knew the old disk, that node saves the new
  number. The old disk is then refused when it comes back.

## 39. A power cut during a write could take the entry before it

A new entry went right behind the last one, often into the same sector. On a drive that
destroys the sector it is writing when the power goes, the cut could take the last entry too,
and that one was acknowledged. In the model it did so in 200 of 200 runs. A vote or the number of the
node's own disk (§38) in that sector could go the same way.

Known since 24 December 2026. §36 fixed the same thing for a start, and had a test for this that
failed, run only with `-quorum.open`.

**Fix:** every write now ends with a padding record that fills the file up to a multiple of 4,096
bytes. So the next write starts in a new block, and nothing that was synced before is written
again. The size is 4,096 and not 512, because file systems commonly write whole blocks of
4,096 bytes, and would write the old sectors again with a smaller padding.
[DECISIONS.md](DECISIONS.md) §11 has the costs and the alternatives.

Pinned by `TestAPowerCutDuringAnAppendLosesNothing`, now without the flag: four kinds of write, sectors
of 512 and 4,096 bytes, power cut at the write and at the fsync, 200 runs each, nothing lost.
In half of its schedules without disk errors the crash simulator now also destroys a sector. With the padding
taken out, both report it (`tools/planted_bugs.py`).

**Old data directories** open as before. The first start copies the log and fills up its end.
**Going back** to an older version does not work: it stops with "unknown record type 7" and
leaves the log unchanged. Both were tried with the version before this one.

**Not covered:**

- A drive that destroys more than the 4,096 byte block it is writing.
- A start without room for a second copy still writes over the log in place (§36).
- If that start also finds no room to fill up the end of an old or torn log, it logs a warning
  and goes on. The next write then shares a block with the last entry. In the model a power cut there
  lost it in 79 of 200 runs. `TestAPowerCutDuringTheFirstAppendAfterAStartWithoutRoom` shows it,
  with `-quorum.open`.
- Damage to the padding of an earlier write stops the start like any other damage (§37),
  although no entry is hurt.
- The drive is a model. No real drive was tested.

## What has not been found

After the §5 fix, the randomized soak did not produce a linearizability
violation in the store itself. §9 is one it missed: the crash simulator reached
it. The soak runs recorded at the time:

```
200 randomized schedules (seeds 70000-70199, alternating 3 and 5 nodes),
48,443 total operations, 0 linearizability violations found.
```

reproducible with:

```sh
go test ./internal/server/ -run TestLinearizabilitySoak \
  -quorum.soak -quorum.soak.seeds=200 -quorum.soak.seedbase=70000 -v
```

Re-run since, on 250 schedules the harness had never seen, to check that the
clean result was not an artefact of those particular seeds:

```sh
go test ./internal/server/ -run TestLinearizabilitySoak \
  -quorum.soak -quorum.soak.seeds=250 -quorum.soak.seedbase=900000 \
  -timeout 180m -v
```

250 schedules, seeds 900000-900249, alternating 3 and 5 nodes, 385.8 s, **0
linearizability violations**. Every schedule passed. The total
operation count from that run was not kept, so the 48,443 above still refers to the 70000
range; these seeds add coverage, not a counted total.

That is a weaker statement than it may look, and it is worth saying plainly: it
means no violation has been found, not that none exists. Every bug on this page
was invisible until the specific fault that exposed it was added to a harness,
and the §5 entry is a reminder that a clean result can also mean the harness
stopped asking the right question. The soak itself injects no clock skew and no
disk faults, its "crash" is a clean stop that closes the log rather than a power
cut, does not reorder or duplicate messages, and has no membership
change inside it. Membership churn is exercised separately by
`TestLinearizabilityAcrossMembershipChanges`. The crash simulator (§9 to §15, and §18)
covers lost unsynced writes, reordered and duplicated messages and membership
changes with power cuts and process crashes, against a model disk and a fake network.

The most likely place for the next real bug, given where the existing four sit,
is the interaction between a membership change and a crash-restart of a node
mid-configuration-change. **That gap is now covered**, by
`TestLinearizabilityAcrossACrashDuringAMembershipChange` in
`internal/server/membership_crash_test.go`, and it has found nothing so far:

```
12 crash-during-reconfiguration schedules (seeds 31000-31011), 1,920 operations
(21 in doubt), 12 of 12 caught the cluster in a joint configuration, 0
linearizability violations found.
```

```sh
go test ./internal/server/ \
  -run TestLinearizabilityAcrossACrashDuringAMembershipChange \
  -quorum.reconfig-crash -v
```

It is gated behind that flag and runs in the nightly, not in `go test ./...`.
CI runs the ordinary suite with `-race -timeout 10m`, and five servers per
schedule with crash-restarts under the race detector does not fit inside it
alongside everything else: ungated, it took `internal/server` past ten minutes,
which CI reports as a hang rather than as a failure with a message. Gated, that
package runs in 106 s.

The crash is aimed rather than timed. A membership change commits in two steps,
and between them the cluster decides by a majority of the old voters *and* a
majority of the new ones; a node crashing there recovers by replaying its own
log, so which configuration it comes back believing depends on how much reached
disk. The harness polls `Status().Config.IsJoint()` and crashes only once it is
true, choosing a victim that votes in both configurations. An earlier draft
crashed on a timer and hit that window in roughly one schedule in six.

The 12-of-12 figure is reported by the test itself and asserted: a run that
catches the joint window zero times fails with "this run exercised nothing the
soak does not" rather than passing. That assertion was checked by disabling the
joint detection and watching the test go red, because a harness that cannot fail
is the thing §5 on this page is about.

Still not covered by any harness here: clock skew, bit rot, and reordering on
the real transport.

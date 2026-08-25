# SCD2 sequencing: what changed, and what you need to know

Read this before deploying. It is the handover for the change that moved the
issue flows from landing-order sequencing to business-time sequencing, and it is
deliberately blunt about the parts that got worse.

---

## 1. The problem we started from

`silver_issue_scd2` could produce a version whose `valid_from_at` equals its
`valid_to_at`. The documented as-of predicate is closed at the start and open at
the end:

```sql
WHERE valid_from_at <= D AND (valid_to_at > D OR valid_to_at IS NULL)
```

No date `D` is ever inside a zero-length interval, so such a version sits in the
table and can never be returned by any point-in-time query. Not a duplicate — an
erasure. `interval_is_ordered` passed on equality by design and never flagged it.

It happened whenever two consecutive different states shared one business
timestamp. AUTO CDC closes a version with the sequence of the row that replaced
it, and the interval was dated from `coalesce(updated_at, _extracted_at)` — so a
payload that merely **re-observed** an unedited issue and resolved to a different
value moved the digest with `updated` standing still.

Three causes: a mapping rule's `effective_from`/`effective_until` boundary, a
bounded restatement's boundary, and a denormalised name changing under a
re-extract. The first two are configuration. The third is still open — see §7.

---

## 2. What changed

**A floor on the version date.** `SilverConfig.floor_sql` raises a payload's
business time to the cutover where a bounded mapping rule or a bounded
correction is what supplied the value. A version opened by a rule change is dated
from when the rule started applying, because that is when it began — the issue was
not touched. `greatest`, so an issue genuinely edited after the cutover keeps its
own later, truer date.

**Tombstones carry Jira's clock.** `extract/audit.py` now reads the `created` off
the `ISSUE_DELETE` audit record and lands it as `_event_at`. A delete closes the
interval when Jira recorded it, not when the sweep noticed — which after an outage
is up to `audit_initial_days` apart, not a run interval.

**Both flows sequence on business time.** The sequence struct is now
`(order_at, seq, row_seq, at)`. `order_at` decides the merge; `(seq, row_seq)`
break the ties, which is the common comparison, not the rare one; `at` is read
**by name** by the projection and is never compared. `silver_issue_current` got
the same leading field — sequenced differently, the two tables would permanently
disagree about whether an issue exists.

**The extractor's wall clock is out of the ordering field**, except on `_op = 'D'`.
This is not cosmetic. `_extracted_at` is `datetime.now(UTC)` at write time, so any
row falling back to it would be stamped "now", outrank every later payload of that
issue, and discard all of them silently. One undated payload would kill a key
permanently. `sequence_is_dated` is now `expect_or_drop` on both source views and
tests `updated_at` rather than the coalesce over it — the old check passed on
exactly the row that is now dangerous.

**`updated_at` is no longer restatable.** It was: `_restatable_columns` offered
every system column, and `value: null` is a supported correction. A restatement
could therefore have removed a row's business time or pushed it into the future,
making `restatement/<env>.yml` an input to *which payload wins*. `created_at`
stays correctable; nothing sequences on it.

---

## 3. Before you deploy

1. **Deploy bronze first.** `_event_at` is a new envelope column. Every record
   landed before this change reads NULL there, which is expected.
2. **Full-refresh both issue tables.** Mandatory — the floor changes `state_hash`
   boundaries and the sequence changes the row set, not just a column.
3. **Verify the discard semantics.** Nobody has confirmed against the runtime that
   AUTO CDC SCD2 *discards* an out-of-order record rather than inserting it as a
   closed historical version. The repo asserts discard in two places; that is an
   assertion, not evidence. Stand up a throwaway pipeline: land a tombstone, then
   land a payload with a lower `updated` and a higher `_seq`, and confirm the
   issue is absent from **both** `silver_issue_current` and the `is_current` row
   set of `silver_issue_scd2`. The SCD1 side needs no confirmation.
4. **Watch `silver_issue_discarded` for the first few runs.** It should be empty.

---

## 4. What is now unrecoverable

**A tombstone written against the wrong issue id is permanent.**

`extract/audit.py` resolves an `ISSUE_DELETE` by issue **key**. That is the
*normal* path, not a fallback: Jira Cloud does not populate `objectItem.id` for
this event, and the observed record shape on your site carries only the name —
`README.md` has the sample. So whatever protects that lookup protects essentially
every delete this system writes.

If the key had moved between issues, the wrong id gets tombstoned. That issue's
`updated` does not move, so every later payload sorts behind the tombstone too.

| recovery lever | works? |
|---|---|
| another incremental run | no — same `updated`, discarded again |
| clearing the issues watermark (README §9) | no — re-reads Jira, `updated` unchanged |
| `extract/full.py` | no — it never touches issues; the issue family is watermarked |
| full refresh of silver | no — replays the same bronze rows, converges on the tombstone |
| deleting the tombstone from bronze | technically, but bronze is immutable by design |
| **editing the issue in Jira** | **yes** — moves `updated` past the tombstone |

Before this change, that mistake self-healed on the next run.

Three things guard it now, all shipped together:

- `_by_key` keeps **every** key an id ever carried, not just its newest. Keeping
  only the newest erased the evidence: once the moved-away issue was re-read under
  its new key, the vacated key had one claimant again and resolved confidently to
  the wrong issue.
- `_issue_id` drops any candidate we have seen **alive** since the delete was
  recorded, by more than one `lookback`. Inside the lookback is index lag; beyond
  it, the key moved. This often *resolves* an ambiguity rather than refusing it.
- `silver_issue_discarded` names issues Jira still returns that neither table
  publishes — so there is something to read instead of a silence.

Watch `ambiguous` and `stale_candidate` in the audit stats. Both climbing is the
system correctly refusing to guess. `unresolved` climbing with them means deletes
are being dropped rather than deferred, and is worth looking at.

---

## 5. What you lose in observability

**AUTO CDC discards silently.** There is no metric, event-log field or expectation
channel that counts a record dropped as out-of-order. `docs/pipeline.md` lists
exactly one drop channel — expectations. You are moving from *provably zero
discards* (the old `(_seq, _row_seq)` pair is strictly monotonic across every
landed row, so the discard path was never taken) to *non-zero and unmeasurable*.

`silver_issue_discarded` is the replacement signal, and it is narrower than what
it replaces: it catches a discarded payload only when the discard leaves the issue
unpublished entirely.

**`interval_is_ordered` is gone**, replaced by `interval_is_nonempty`. The old one
became unfalsifiable: a record only merges if it sorts after what it replaces, and
`order_at` leads, so the interval cannot run backwards. Leaving a dead expectation
that people trust is worse than removing it.

---

## 6. Two things I should flag about the reasoning

**The resurrection risk was smaller than it first looked.** The issue-extraction
watermark and the audit watermark are coupled — both call
`window_start(wm, cfg.lookback, fallback)` with the same 90-minute lookback and
both advance to `run_start`. So a run that returns a stale hit for a deleted issue
also re-reads that same `ISSUE_DELETE` record and re-tombstones it, in the same
run, with the sweep running after extraction. Resurrection only sticks if the
stale hit lands more than roughly lookback + run-interval after the delete, and
observed index lag is minutes. It is not zero — the `max_deletes_per_run` cap and
the deferral path break the coupling — but it was not the standing hazard it
appeared to be.

**The stronger justification is phantom versions.** A stale search hit whose
tracked columns differ opened a spurious SCD2 version that no later run removed,
and rewrote the open row's `payload` to the stale copy. On
`silver_issue_current`, which sequenced on landing order alone, an older copy
returned by a later run simply **overwrote** a fresher row — the spine moved
backwards. That damage was durable. The resurrection was mostly self-correcting.
If you revisit this decision, weigh it on the phantom-version argument.

---

## 7. Still open

**Denormalised name columns.** Around 16 of the ~56 tracked columns are names
owned by *other* objects — `status_name`, `assignee_display_name`, `project_name`,
component and fix-version names. Rename a status or a user and no issue is edited,
so ordinary runs re-land nothing and the history quietly keeps the stale name. But
on a full re-extract every affected issue's digest moves with its `updated`
frozen: one zero-length version per issue, potentially site-wide.

This is a **larger** source of the problem you originally raised than mapping
cutovers are, and the floor does not address it. `interval_is_nonempty` will
report it. The options, when you want to pick one up:

- exclude the name columns that have an id twin from the digest, the way the
  comment/watch/vote counts already are — a rename then updates the open row in
  place, while a real transition still opens a version because `status_id` moves
- add a per-environment "published but never state-defining" list
- leave it and accept the versions

Keep option-valued canonical fields (team, severity, approval status) tracked
either way: for those the name is the only value there is.

**Historical tombstones keep their sweep-time dates.** `_event_at` is NULL on
every tombstone landed before this change, so on the full refresh those fall back
to `_extracted_at` and close their intervals where they always did. Not a
regression — it is the status quo — but new deletes will be dated more accurately
than old ones, and a query spanning the boundary will see the seam. The delete
instants are all still in `silver_audit_records.created_at` if you ever want to
reconcile them; joining them back is awkward because the audit record names the
issue *key* it died under while the tombstone was resolved to a numeric id.

**No test exercises either `sequence_by`.** The suites cover the floor builder,
the ordering-column refusal and the audit guards, but the merge semantics
themselves are only verifiable on a real pipeline. See §3.4.

---

## 8. Where the code is

| what | where |
|---|---|
| the sequence struct, both flows, the expectations | `pipelines/silver/10_issue_tables.py` |
| `floor_sql` — combining, gating off tombstones, tracked-only | `silver/schema.py` |
| the per-column floor `CASE`, and the year-1 sentinel guard | `silver/fieldmap.py` — `column_effective_from_sql`, `_floor_then` |
| the bounded-correction floor | `silver/restatement.py` — `Resolution.effective_from_sql` |
| `ORDERING_COLUMNS` — why `updated_at` cannot be restated | `silver/schema.py` |
| reading the delete instant, the key map, the staleness guard | `extract/audit.py` |
| `_event_at` on the envelope | `extract/landing.py`, `pipelines/bronze/00_landing.py` |
| the detector | `pipelines/silver/40_audit.py` — `issue_discarded` |
| runbook | `README.md` §9, `docs/queries.md` |

One subtlety worth knowing if you touch the floor builder: `Window.is_bounded` is
true when **either** bound is set, and `Window.start` defaults to `MIN_INSTANT`
(year 1). A rule written with only `effective_until` is a branch like any other,
and rendering its start literally emits a non-NULL year-1 constant that survives
`greatest()` and dates every pre-cutover payload to `0001-01-01`. `_floor_then`
guards it the same way `window_sql` does. There is a test.

The other: the floor `CASE` is emitted **branch for branch** with the value
`CASE`, including branches whose floor is NULL. Omitting an uninteresting branch
does not make a row stop matching — it falls through to a later branch whose
predicate it also satisfies and takes that rule's start instead. A named-project
rule open at the start sitting in front of a `*` rule with an `effective_from` is
exactly that shape.

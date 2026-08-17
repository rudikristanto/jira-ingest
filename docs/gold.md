# The gold layer

**Status: built.** 24 datasets, `conf/gold.yml`, and two test files that need no
Databricks. What is *not* settled is the six definitions in
[§8](#8-the-definitions-that-need-an-owner) and the status names in
`conf/gold.yml` — those were written against the model as described rather than
read off the site, and they move real numbers. Read
[§9](#9-gold_model_exception--conformance-and-coverage) before anybody sees a
dashboard.

Silver stops at *what happened, in plain columns*. Gold is where the definitions
live: what "on track" means, when the clock starts, which ancestor counts as the
project, what a commitment is and when it was made. Every one of those is an
opinion somebody has to own, and the whole point of putting them here is that
there is exactly one place to argue with them.

Three audiences, in descending order of how much they constrain the design:

1. **Genie.** Natural-language questions against the schema. Genie reads table
   and column *comments* as its prompt, so a comment is not documentation here,
   it is code. It also does badly with many-table joins, arrays, cryptic ids and
   two columns that could plausibly answer the same question. That pushes gold
   towards **few, wide, unambiguously named tables**.
2. **Executive dashboards.** Small result sets, current state, one number per
   tile, trend over time. Wants pre-computed answers, not window functions.
3. **Analysts.** Will join anything, and need the event grain underneath every
   headline number so a surprising tile can be taken apart.

The layer serves all three from one set of tables: event-grain facts, and thin
role views over a wide issue spine. Nothing is duplicated, nothing is a copy.

---

## 1. Where it runs

A third folder in the same pipeline:

```
src/jira_lakehouse/
  gold/                 model  lineage  schema               ← from the wheel
  pipelines/
    bronze/   00_landing
    silver/   00_field_map … 40_audit
    gold/     10_dimensions  20_lineage  30_events
              40_issue  50_marts  60_conformance
```

`resources/jira_lakehouse.pipeline.yml` already globs
`../src/jira_lakehouse/pipelines/**`, so gold joined the graph with no scheduling
change: it reads silver tables, the reads create the dependency edges, and a full
refresh rebuilds all three layers consistently from the Volume. Same trade as
silver — a gold flow that fails fails the update — and the same answer: nothing
in gold raises on bad configuration, it publishes a row in
`gold_model_exception` (§9).

The file numbers are the dependency order, and it is not the order you would
guess. `30_events` comes before `40_issue` because the issue spine needs the
status history to backstop its actual dates and the baseline table to know what
was committed; `50_marts` comes after because every mart is a filter over the
spine. Lakeflow derives the real ordering from the reads, so the numbers are for
whoever is reading the folder.

**One schema by default; its own schema on request.** `jira.gold_schema` is empty
out of the box, which publishes gold into the same schema as bronze and silver,
told apart by the `gold_` prefix. That configuration works everywhere.

Set it to `gold` and every dataset becomes `<catalog>.<schema>.gold_*` and lands
in a schema of its own. Worth doing, for a reason that has nothing to do with
naming: access control. Analysts and executives get `SELECT` on gold and nothing
else, and a Genie space is scoped to a schema — pointing one at `main.bronze`
would put 29 landing tables of raw VARIANT in front of it and make every answer
worse. It is opt-in rather than the default because publishing to more than one
schema from one pipeline needs the workspace to support it, and because the
schema has to exist and be granted first — gold does not create it.

Naming follows `naming.compose`: `jira.gold_table_prefix` (default `gold`) and
`jira.gold_table_suffix`, added to `naming.LAYERS`. `assert_distinct` then covers
three layers instead of two with no other change — the collision check already
loops pairwise over whatever is in that dict. Gold drops out of that check when it
has a schema of its own, because two layers can only collide inside one schema and
including it there would refuse a configuration that works.

The prefix survives the schema move on purpose. `gold.issue` sitting next to
`bronze.issues` is one keystroke from a very confusing mistake, and a table whose
name says which layer it belongs to stays unambiguous in a query that joins two of
them.

---

## 2. The semantic model file — `conf/gold.yml`

Everything in the organisational model is a **site convention**: that papers live
in `PPM`, that the governance space is `ARB`, that the permit issue type is
called "Permit to Build", that a paper reaches delivery through a link Jira calls
"relates to". None of that is in Jira's data model. All of it is renameable, and
some of it differs per environment.

Hardcoding those strings in gold SQL would repeat exactly the mistake silver
exists to prevent, so gold gets its own configuration file, on the same terms:
one file, read at graph-build time, resolved into SQL, and every unresolved rule
becomes a row in an error table rather than an exception.

One file, not one per environment. Custom field *numbers* differ per site, which
is why `conf/<env>.yml` is split; issue type names and project keys are the same
in dev, UAT and production because they are the business's vocabulary, not Jira's
auto-increment. If that turns out to be false on your site, the file splits the
same way silver's did.

**It does cross-check against silver, though.** The `dates:` and `gates:` blocks
name silver columns, and a name silver does not publish is an `unknown_date_column`
or `unknown_gate_field` error rather than an `AnalysisException` halfway through an
update. That check is currently telling you something: the shipped file names
`dev.yml`'s canonical fields, and `uat.yml` / `prd.yml` still carry the original
example field set, so gold reports 13 errors against either of them. The fix is in
those two files — the same thing `tests/test_fieldmap.py` is failing about — not
here.

```
$ python tests/test_gold_model.py
conf/gold.yml resolves against conf/dev.yml with no errors
all 10 roles mapped | 4 gates | 6 funnel stages
```

```yaml
model_version: 1

# ---------------------------------------------------------------- spaces
# Which Jira projects play which part. `delivery: ["*"]` means "everything not
# claimed above", so a new delivery space needs no change here.
spaces:
  planning:   ["PPM"]
  governance: ["ARB"]
  delivery:   ["*"]

# ---------------------------------------------------------------- roles
# issue_type_name -> the part it plays in the portfolio model. Matched
# case-insensitively on the *name*, because the id is per-site like a custom
# field number. An issue type named here that Jira does not have is an error
# row; an issue type Jira has that is named nowhere gets role `other` and is
# still published — the unstructured half of the estate has to survive.
roles:
  strategy_paper: ["Strategy Paper"]
  project_paper:  ["Project Paper"]
  work_paper:     ["Work Paper"]
  permit:         ["Permit to Build"]
  initiative:     ["Initiative"]
  epic:           ["Epic"]
  story:          ["Story"]
  task:           ["Standard Task", "Engineering Task"]
  bug:            ["Bug"]
  subtask:        ["Sub Task"]

# ---------------------------------------------------------------- links
# Which link types may carry portfolio structure. The *edge* is classified by
# the roles at its two ends, not by the link type — see §4.2. Leave empty to
# accept any link type.
links:
  portfolio_link_types: ["Relates"]

# ---------------------------------------------------------------- dates
# The normalised schedule vocabulary. Each entry is a coalesce order over
# canonical columns, resolved per role, so `plan_end_date` means the same thing
# on a paper and on a story and no query needs a CASE per issue type.
dates:
  plan_start:
    default: [planned_start_date, start_date]
    permit:  [start_date]
  plan_end:
    default: [planned_end_date, due_date]
    permit:  [due_date]
    epic:    [due_date, planned_end_date]
  plan_go_live:
    default: [planned_go_live_date, release_date]
  actual_start:
    default: [actual_start_date]        # backstopped by first `indeterminate`
  actual_end:
    default: [actual_completion_date]   # backstopped by first `done`

# ---------------------------------------------------------------- gates
# The approval funnel. `field` is a canonical name from conf/<env>.yml;
# `granted_values` is the vocabulary that counts as passed.
gates:
  prf:       { field: prf_approval,                 granted_values: ["Yes", "Approved"] }
  fd:        { field: fd_approval,                  granted_values: ["Yes", "Approved"] }
  director:  { field: director_of_tech_approval,    granted_values: ["Yes", "Approved"] }
  eab:       { field: eab_approval,                 granted_values: ["Yes", "Approved"] }

# Workflow statuses that define the funnel, by name. Anything unlisted is
# `other` and shows up in gold_model_exception with a count, which is how you
# discover the status somebody added last month.
funnel:
  draft:     ["Draft", "New"]
  in_review: ["In Review", "Under Review", "Pending Approval"]
  approved:  ["Approved", "Permit Granted"]
  rejected:  ["Rejected", "Declined"]
  cancelled: ["Cancelled", "Withdrawn"]

# ---------------------------------------------------------------- policy
# The thresholds. Everything a business owner is entitled to change without
# touching SQL lives here, and changing one is a full refresh of gold only.
policy:
  baseline_anchor:      approval     # approval | first_value
  completion_event:     first_done   # first_done | resolved_at | actual_completion
  progress_basis:       child_count  # child_count | story_points
  story_point_column:   story_point_estimate   # the site has two; pick one
  backstop_actual_dates: true        # fill empty actual dates from status history
  stale_days:           30
  at_risk_slip_days:    7
  off_track_slip_days:  30
  late_start_grace_days: 5
  fiscal_year_start_month: 1
  working_days: [1, 2, 3, 4, 5]      # Mon–Fri; holidays are a table, not a list
```

`baseline_anchor`, `completion_event` and `progress_basis` are the three that
change the headline numbers rather than the edges, and §8 is about why each one
is a real choice.

---

## 3. The one-row-per-issue rule

Before any of the tables: **`gold_issue` and `gold_issue_lineage` have exactly
one row per issue, always.** Not "usually". Not "unless an initiative is linked
to two papers".

This is the load-bearing invariant of the layer, and it is worth being blunt
about why. Executives roll up. If a story appears twice because its initiative
was linked to two papers, every count, every sum of story points and every
capacity number is silently inflated, on a dashboard nobody will reconcile
against Jira. A join that fans out is not a bug you find; it is a number you
believe.

So wherever the real world is many-to-many, gold resolves it two ways at once:

* the **wide table** carries the deterministically chosen single value plus a
  count and an `is_ambiguous_*` flag, and
* a **bridge table** carries the full relationship with an allocation weight, so
  a division-level or multi-paper rollup can be made additive on purpose.

Two places this bites, both real here: an initiative linked to more than one
paper (§4.2), and the multi-select `tech_delivery_division_names` on strategy
papers (§5).

---

## 4. `gold_issue_lineage` — the chain, resolved once

The single most valuable table in the layer, and the only genuinely hard one.
Everything from "which stories belong to PPM-123" to "full chain from strategy to
sub-task" is a `WHERE` clause against it instead of a recursive query somebody
has to get right in a dashboard.

One row per issue. Columns:

| | |
|---|---|
| `issue_id`, `issue_key`, `issue_role`, `space_role` | the issue itself |
| `subtask_key`, `work_item_key`, `epic_key`, `initiative_key` | its delivery ancestry, each NULL if absent |
| `paper_key`, `paper_role`, `strategy_key`, `permit_key` | its planning and governance ancestry |
| `portfolio_key` | `strategy_key` if there is one, else `paper_key` — the grouping executives think in |
| `delivery_project_key`, `paper_project_key` | which spaces the two halves live in |
| `lineage_depth`, `is_orphan` | |
| `lineage_status` | `complete`, `no_paper`, `no_permit`, `no_initiative`, `ambiguous_paper`, `orphan`, `unmodelled` |
| `is_ambiguous_paper`, `paper_link_count` | §3 |

### 4.1 Climbing the parent tree

The delivery hierarchy is `parent_issue_id`, at most four hops
(sub-task → work item → epic → initiative), so it is four left self-joins rather
than a recursive CTE — bounded, cheap, and it cannot loop.

**Ancestors are assigned to slots by their role, not by hop count.** That is the
whole trick, and it is what makes the table survive the estate as it actually is.
A story sitting directly under an initiative with no epic, an epic with no
initiative, a sub-task hung off an epic — all of those are one hop short or long,
and hop-count assignment would put an initiative key in `epic_key`. Climbing to
collect the ancestor set and then picking `epic_key` as *the ancestor whose role
is `epic`* is correct for every ragged shape, including the ones nobody has
created yet.

Project papers climb the same way: a project paper's parent is its strategy
paper, so `strategy_key` falls out of the same pass.

A cycle — which Jira should not allow and data occasionally contains anyway —
terminates at the hop cap and sets `lineage_status = 'orphan'` with a
`gold_model_exception` row. It does not recurse forever and it does not fail the
update.

### 4.2 The link hops

Two edges, both carried by "relates to":

```
project paper ──relates to──► permit to build      1:1
project paper ──relates to──► initiative           1:N
```

Three things about `silver_issue_link` decide the implementation.

**A link appears twice.** Silver publishes one row per *directed* link from each
issue that holds it, so a visible paper↔initiative link is two rows. Orienting
the edge by the **roles at its ends** rather than by `link_direction` collapses
them to one, and `DISTINCT` after orientation is what keeps it that way. Reading
`link_direction` instead would keep both rows and fan out every rollup — the
failure §3 exists to prevent.

**The link type does not identify the edge.** Paper→permit and paper→initiative
are the same "relates to" link. The pair of roles is what distinguishes them, so
classification is `(source_role, target_role)` and
`links.portfolio_link_types` is only an allowlist — set it to `[]` and any link
type works, with no other change.

**The far end may be invisible.** `related_issue_is_invisible` marks a link into
a project the token cannot see. Those become `lineage_status = 'no_paper'` with
an exception row naming the key, not a silently missing chain — "the API token
lost access to the ARB project" and "nobody created the permit" produce the same
empty dashboard tile otherwise.

**Ambiguity, when 1:1 and 1:N are violated.** The model says one permit per
paper and one paper per initiative. Reality will disagree. The rule: pick the
oldest by `created_at` (stable, and the first one is nearly always the real one),
set `is_ambiguous_paper`, count the rest in `paper_link_count`, and emit a
`gold_model_exception` row per violation. The table stays one row per issue; the
violation is visible; nobody's numbers double.

### 4.3 The unstructured half

The user's estate has a second, template-driven way of working that fits none of
this. Those issues are **published, not dropped**: role `other`,
`lineage_status = 'unmodelled'`, every date and health column computed the same
way, no portfolio ancestry. Filtering them out of the exec marts is a `WHERE
lineage_status <> 'unmodelled'`, and their share of the estate is itself a number
worth putting on a dashboard — a portfolio view built on 60% of the work should
say so on the tile rather than in a footnote.

---

## 5. Dimensions

Thin, conformed, and the place the STRING-vs-BIGINT decision silver deferred gets
made: **gold casts every numeric-looking id to BIGINT, once, in both the fact and
the dimension, from one piece of code.** Silver kept Jira's strings because seven
of its 22 reference keys are not numbers and a partial rule applied in two places
is a join that silently returns nothing. Gold is one layer and one author, so the
cast is cheap here and the ordering is right.

| | grain | from |
|---|---|---|
| `gold_dim_date` | one row per day | generated; fiscal calendar from `policy.fiscal_year_start_month`, `is_working_day`, quarter, ISO week |
| `gold_dim_issue_type` | one row per issue type | `silver_issue_types` + `roles` |
| `gold_dim_status` | one row per status | `silver_status` + `funnel` |
| `gold_dim_project` | one row per project | `silver_projects` + `spaces` |
| `gold_dim_person` | one row per account | `silver_users` |
| `gold_dim_team` | one row per team | distinct `team_id`/`team_name` |
| `gold_dim_sprint` | one row per sprint | `silver_sprints` (already de-duplicated per sprint) |
| `gold_dim_division` | one row per tech delivery division | distinct union of the single- and multi-select fields |

`gold_dim_division` is the seam the HR and finance join lands on later. It is
built now, from `tech_delivery_division_id`/`_name` (project and work papers) and
`tech_delivery_division_ids`/`_names` (strategy papers) unioned on id, so the day
that data arrives it is a join to an existing key rather than a redesign. Keeping
both id and name matters: names get renamed, ids do not.

`gold_issue_division` is the **bridge**, one row per (issue, division), with
`allocation_weight = 1.0 / division_count`. A strategy paper with three divisions
produces three rows summing to one. `gold_issue` carries
`primary_division_name` and `division_count` for the single-value case, so the
common question needs no join and the multi-division question cannot
double-count. Genie is pointed at the wide column; the bridge is for analysts.

---

## 6. The facts

### `gold_issue` — one row per issue, current, wide

The table that answers most questions and the one Genie should reach for first.
`silver_issue_current`, plus the lineage, plus the normalised dates, plus the
health verdict, plus the counters that would otherwise be a window function in
every query.

Groups, in publication order:

| group | columns |
|---|---|
| identity | `issue_id` (BIGINT), `issue_key`, `summary`, `issue_role`, `issue_type_name`, `space_role`, `project_key`, `project_name` |
| lineage | every column of `gold_issue_lineage`, joined flat |
| people | `assignee_display_name`, `owner_display_name`, `project_manager_display_name`, `reporter_display_name`, `team_name`, `primary_division_name`, `division_count` |
| status | `status_name`, `status_category_key`, `funnel_stage`, `resolution_name`, `is_done`, `is_cancelled` |
| schedule | `plan_start_date`, `plan_end_date`, `plan_go_live_date`, `actual_start_date`, `actual_end_date`, and `plan_end_date_source` / `actual_end_date_source` |
| baseline | `baseline_end_date`, `baseline_set_at`, `rebaseline_count`, `slip_days` |
| health | `is_overdue`, `days_overdue`, `days_behind_commit`, `days_since_update`, `is_stale`, `is_blocked`, `health_status`, `health_reason`, `risk_score`, `rag_status_name`, `rag_disagrees` |
| progress | `child_count`, `child_done_count`, `descendant_count`, `descendant_done_count`, `pct_complete`, `story_points`, `story_points_done` |
| cycle | `lead_time_days`, `cycle_time_days`, `days_in_current_status` |
| grain tail | `created_at`, `updated_at`, `resolved_at`, `_gold_built_at` |

**It is built in two passes, and the reason is a cycle.** An issue's health depends
on the health of the work below it — a paper whose epics are all off track is not
on track, whatever its own dates say — and that is a table depending on itself.
`gold_issue_base` breaks it: every measurement and a first-pass verdict with no
input from below. `gold_issue` rolls those verdicts up and recomputes. It is
internal, its comment says so, and one level of rollup is enough because
`gold_issue_lineage` has already flattened the tree — an initiative's descendants
include its stories, not only its epics, so nothing has to propagate hop by hop.

Five things in there are decisions rather than projections.

**The normalised dates.** Each role carries a different subset of the seven date
fields, all optional. `plan_end_date` resolves `planned_end_date` then `due_date`
(and `due_date` first on epics, where the due date is the commitment and the
planned date often is not set) per `dates:` in the model file. The `*_source`
column names which field supplied the value, so "why is this date different from
Jira" is answerable without reading the config. The raw canonical columns stay on
the table too — normalising is not hiding.

**`actual_start_date` and `actual_end_date` are backstopped by the changelog.**
The custom fields are optional and frequently empty. Where they are NULL, gold
falls back to the first transition into `indeterminate` and into `done`
respectively, from `gold_status_interval`. `*_source` says which happened. Cycle
time on a dataset where half the actual-date fields are blank is otherwise not a
metric, it is a survey of who fills forms in.

**`health_status` and `health_reason`.** One rule, in one place:

```
delivered     status_category = 'done'
cancelled     resolution or status in funnel.cancelled
unscheduled   no plan_end_date and no due_date
late_start    not started and plan_start_date < today - late_start_grace_days
off_track     days_overdue > off_track_slip_days  OR  slip_days > off_track_slip_days
at_risk       days_overdue > 0  OR  slip_days > at_risk_slip_days
              OR is_stale  OR is_blocked  OR any child off_track
on_track      otherwise
```

`health_reason` is the human sentence — `"overdue 12d; rebaselined twice;
3 of 8 epics off track"` — because the first question after any red tile is
"why", and a column answers it without a drill-through. `risk_score` is the
numeric ordering behind *which project is most at risk right now*, so that
question is `ORDER BY risk_score DESC LIMIT 10` rather than an argument about
sort order.

**`rag_disagrees`.** Jira's own `rag_status_name` is kept beside the derived
verdict, and the boolean marks where they differ. A portfolio where the reported
RAG is green and the data says off-track is a governance finding in its own
right, and it is one column.

### `gold_status_interval` — one row per issue per status period

Dwell time, at Jira's granularity rather than the extractor's. Built from
`silver_issue_change` where `change_category = 'status'` — one row per
transition, with `changed_at`, both status ids, and the interval closed by the
next transition — plus a synthetic first interval from `created_at` to the first
transition, and an open last interval to now.

Built from the *change* table rather than from `silver_issue_scd2_changelog`
deliberately. That table would give the same intervals only if
`issue_scd2_changelog.tracked_columns` were narrowed to `[status_id]`, and that
setting is global to the table and serves other purposes. Deriving intervals here
means gold's cycle time does not depend on a config knob somebody may widen for
an unrelated reason.

Columns: `issue_id`, `issue_key`, `interval_seq`, `status_id`, `status_name`,
`status_category_key`, `funnel_stage`, `entered_at`, `exited_at`, `is_open`,
`duration_hours`, `duration_days`, `working_days`, `entered_by_display_name`,
`is_first_indeterminate`, `is_first_done`, plus the issue's role, project and
lineage keys so a bottleneck can be sliced without a join.

Answers *time spent per status* and *where work stalls* directly:
`AVG(duration_days) BY status_name, issue_role`, and the open intervals with
large `duration_days` are the stalls, today.

### `gold_value_change` — one row per meaningful field change

`silver_issue_change`, filtered to what the business tracks, with the lineage
attached and one column that makes it readable:

```
change_narrative   "Due date moved from 2026-03-01 to 2026-04-15 (+45d) by Jane Doe"
```

That column is what turns *show me the full history of PPM-123* into
`SELECT changed_at, change_narrative FROM gold_value_change WHERE issue_key =
'PPM-123' ORDER BY changed_at` — a timeline a person can read, from a question
Genie can translate.

Everything is published; `is_material` marks the subset the model cares about
(status, the schedule dates, approvals, assignee, scope, estimate) and is the
default filter. `history_id` groups the items of a single Jira transaction, so
"one edit that changed four fields" can be collapsed to one row when that reads
better. `date_shift_days` and `number_delta` come through from silver already
parsed.

One caveat worth carrying into gold rather than discovering later: **custom date
fields arrive in the changelog as display text**. Silver parses with `try_to_date`,
so a site rendering `30/Jul/26` recovers NULL rather than a wrong date. Gold
counts those in `gold_model_exception` (§9) — a schedule-change row with a
non-null `to_value` and a null `to_date` is a parse failure, and unparsed
schedule changes are exactly the rows the baseline is built from.

### `gold_baseline` — one row per issue per baseline version

The rebaselining table. Version 1 is the commitment; every subsequent change to
the planned end date opens a new version.

| | |
|---|---|
| `baseline_seq` | 1 = the commitment |
| `baseline_end_date`, `previous_end_date`, `shift_days` | |
| `set_at`, `set_by_display_name` | |
| `anchor` | what made version 1: `approval`, `first_value`, `permit_due_date` |

*Which projects have been rebaselined more than once* is
`rebaseline_count > 1` on `gold_issue`, and the detail is here. *Are we deviating
from plan* is `SUM(shift_days)` over a period — a portfolio drifting right shows
up as a positive trend long before anything is formally late, which is the
signal the question is actually asking for.

### `gold_completion` — one row per completion event

Throughput and velocity. One row per issue that reached done, with `completed_at`
(from `policy.completion_event`), `completed_date`, the issue's role, team,
sprint, division, lineage, story points, `lead_time_days` and `cycle_time_days`.

An event fact, not a filter on `gold_issue`, for one reason: an issue can be
reopened. `gold_issue.is_done` is a state and answers "how many are done now";
this table answers "how many moved to done in the last 30 days", and those are
different numbers that people ask in nearly the same words. Keeping them in two
tables with two names is what stops the wrong one being served.

### `gold_issue_daily` — one row per (date, issue), portfolio scope

The trend fact. Scope is deliberately narrow: roles `strategy_paper`,
`project_paper`, `work_paper`, `permit`, `initiative` and `epic` only. That is
thousands of issues, not hundreds of thousands, so a daily grain is a few million
rows a year and every "over time" question is a `GROUP BY snapshot_date`.

Story-level trend does **not** need this table — throughput comes from
`gold_completion` by `completed_date`, and slippage from `gold_baseline` by
`set_at`. Snapshotting stories daily would multiply the layer's storage for
questions that are already answered by event grain.

Built from `silver_issue_scd2_changelog`, which backdates version 1 to
`created_at` and therefore gives an honest history from before ingestion started
— the one place that table's synthetic first version is worth the recompute it
costs.

### `gold_approval` — one row per (issue, gate)

`gate_name`, `gate_state` (`granted` / `pending` / `not_required`), `granted_at`
(from the changelog, when the field moved into `granted_values`),
`granted_by_display_name`, `days_in_gate`, plus `funnel_stage` and
`days_in_stage` from the workflow status.

The funnel counts — *how many papers are in draft / review / approved* — come off
`gold_issue.funnel_stage` without touching this table; this one answers
time-to-approval and which gate is the slow one.

---

## 7. The marts

Views over `gold_issue`, not copies. One definition, several grains.

| | |
|---|---|
| `gold_paper` | one row per paper. **The executive table.** Every `gold_issue` column, plus rollups from the whole chain below it: `permit_key` and permit status, `initiative_count`, `epic_count`, `story_count`, `pct_complete`, `worst_child_health`, `open_risk_count`, `next_milestone_date`. *Which project is most at risk right now* is `ORDER BY risk_score DESC` here. |
| `gold_initiative` | one row per initiative, with `pct_complete` both ways (§8) and its paper and permit attached. *Which initiatives are less than 25% complete* is one predicate. |
| `gold_permit` | one row per permit, with its paper and the gap between permit approval and delivery start — the governance-to-execution latency nobody currently measures. |
| `gold_traceability` | one row per leaf issue with the full chain denormalised: strategy → paper → permit → initiative → epic → work item → sub-task, keys *and* summaries. The "show me the whole chain" table, and the one to export when somebody asks for evidence. |

Rollups on `gold_paper` are computed once, in the gold build, from
`gold_issue_lineage` — not in the view. A view that aggregates is a view that
gets slow at exactly the moment an executive opens it.

---

## 8. The definitions that need an owner

Six choices where the sensible options give materially different numbers. Each
has a default in `conf/gold.yml` so nothing is blocked; each is worth a decision
before the first dashboard is shown to anyone, because changing one later moves
every historical number and somebody will notice.

**1. What is the committed baseline?** `policy.baseline_anchor`.

| | |
|---|---|
| `approval` *(default)* | the planned end date at the moment the paper reached an `approved` status. The commitment is what governance signed off, which is what "variance to committed baseline" means in every governance forum. Falls back to `first_value` for issues that were never formally approved. |
| `first_value` | the value in force at creation — the `from` of the first recorded change to it, or the current value if it never changed. Simple, always available, and flatters delivery: a date set after three months of scoping is not a commitment. |

Both are one rule with two anchor instants — "the value in force at the anchor" —
which is why adding a third (the permit's due date, say) is a line in
`BASELINE_ANCHORS` and an anchor expression, not a new code path. Only the two are
implemented.

Only changes to the column the issue's *own role* plans against count as
rebaselining. An epic plans against `due_date` and a paper against
`planned_end_date`, so an edit to a date that role does not plan on is not a
baseline move — which is what stops "rebaselined" counting form-filling.

**2. When is something done?** `policy.completion_event`. First entry into a
`done` status category (default), `resolved_at`, or the `actual_completion_date`
custom field. They differ: issues get resolved and reopened, and the custom field
is optional and often blank. The default is the only one that is always populated
and always means the same thing.

**3. What is percent complete?** `policy.progress_basis`. Child count (default)
or story points. Points are the better measure where they are filled in; count is
the one that never returns NULL. Both are published on `gold_initiative`
regardless — `pct_complete_by_count` and `pct_complete_by_points` — and the
policy decides which `pct_complete` aliases. Note the site has **two** point
fields, `story_point` and `story_point_estimate`; which is authoritative is a
question for whoever configured them, and until it is answered the points basis
is not trustworthy.

**4. Calendar days or working days?** Both are published on every duration
(`duration_days` and `working_days`), so this is a default for dashboards rather
than a build decision. Slippage in calendar days, cycle time in working days is
the usual split. A holiday calendar is a small table gold reads if it exists and
ignores if it does not.

**5. Does the funnel come from status or from the approval fields?** Both exist —
a workflow status *and* four approval custom fields. Gold publishes
`funnel_stage` from status and gate state from the fields, and
`gold_model_exception` counts the disagreements. If they disagree often, the
answer is a conversation about process, and the count is how you start it.

**6. Can an initiative belong to more than one paper?** If yes, the bridge is the
truth and rollups need the allocation weight. If no, every occurrence is a data
quality defect and the exception rows are a worklist. The default assumes no.

---

## 9. `gold_model_exception` — conformance and coverage

Same idea as `silver_field_mapping_error`, one layer up, and for the same reason:
the failure being guarded against is a dashboard that is quietly built on 60% of
the estate. Empty is not the expected state here — Jira data never is — so the
table is a worklist with counts, and the coverage numbers belong on the exec
dashboard itself.

| `check_name` | Severity | |
|---|---|---|
| `paper_without_permit` | warning | 1:1 violated, low side |
| `paper_with_multiple_permits` | error | 1:1 violated, high side; the oldest wins |
| `initiative_without_paper` | warning | delivery with no planning ancestry |
| `initiative_with_multiple_papers` | error | fan-out prevented; see §3 |
| `orphan_delivery_issue` | warning | no parent, no link, role in the delivery model |
| `parent_cycle` | error | the hop cap fired |
| `invisible_link_target` | error | the far end is in a project the token cannot see — a permissions problem that looks like missing data |
| `unmodelled_issue_type` | info | an issue type no `roles` entry names, with a count. The to-do list for `conf/gold.yml` |
| `unknown_status` | info | a status no `funnel` entry names |
| `unparsed_schedule_change` | warning | changelog date text the parse could not read; the baseline is built from these |
| `funnel_gate_disagreement` | warning | status says approved, a gate does not |
| `missing_plan_end_date` | info | by role — the denominator behind every health number |
| `missing_division` | info | papers with no division; the HR/finance join will not reach them |

Plus a `gold_coverage` view: percentage of issues with complete lineage, by
space and role, one row per day. That is the number to put next to any portfolio
tile.

---

## 10. Making Genie answer well

Genie is a consumer with requirements, not a viewer. Five things it needs, in
order of impact:

**1. Comments are the prompt.** Every gold table and every column gets a comment
written for a reader who does not know Jira. `days_behind_commit` needs to say
"calendar days between the committed baseline end date and today, positive when
late, NULL when there is no baseline" — not "days behind". Budget real time for
this; it is the highest-leverage text in the layer.

**2. One obvious table per question shape.** Six tables in the Genie space:
`gold_issue`, `gold_paper`, `gold_status_interval`, `gold_value_change`,
`gold_completion`, `gold_dim_date`. The rest of gold stays available to analysts
and out of Genie's context. Two tables that could both answer "how many stories
are done" is the most common way Genie gets it wrong.

**3. Names people actually say.** `issue_key` not `issue_id` in every
human-facing position, `paper_key`, `permit_key`, `initiative_key`,
`division_name`, `health_status`. Add synonyms in the space instructions:
*paper* = project paper, *permit* = ARB permit to build, *space* = Jira project,
*PPM* = the planning space.

**4. No arrays, no ambiguity.** Genie is poor at `array_contains`. The wide
tables carry scalars (`primary_division_name`, `sprint_name`); the arrays stay in
silver and in the bridges. Where two columns could answer the same question, one
is renamed to say what makes it different — `is_done` (state) versus
`completed_at` (event).

**5. Curated examples, versioned.** Genie spaces take general instructions and
example SQL. Keep both in the repo (`genie/instructions.md`, `genie/examples/`),
deploy them with the bundle, and seed the examples with exactly the questions in
§11 — a benchmark set that tells you whether a schema change broke an answer.
Where a definition must never drift (cycle time, on-track), consider a UC metric
view so the definition is a trusted asset rather than something Genie rederives.

---

## 11. The questions, and what answers them

| Question | Table | Shape |
|---|---|---|
| Changes to due date, status or any tracked column | `gold_value_change` | filter `is_material`, `change_category` |
| Portfolio delivery health, on track / at risk | `gold_paper`, `gold_issue` | `health_status`, `health_reason` |
| Cycle time and status bottlenecks | `gold_status_interval` | `AVG(duration_days) BY status_name` |
| Approved paper → permit → initiative progress | `gold_paper` | `funnel_stage`, `permit_key`, `pct_complete` |
| Throughput / velocity per week or month | `gold_completion` | `GROUP BY completed_date` |
| Approval funnel: draft / review / approved | `gold_issue.funnel_stage`, `gold_approval` | counts, and time in gate |
| Aging / stale, no update in N days | `gold_issue` | `is_stale`, `days_since_update` |
| Full chain strategy → paper → permit → initiative → epic → story → sub-task | `gold_traceability` | one row per leaf |
| Variance to committed baseline, over time | `gold_baseline`, `gold_issue_daily` | `shift_days` by period |
| Which projects are most at risk right now | `gold_paper` | `ORDER BY risk_score DESC` |
| Which deliverables are behind their committed dates | `gold_issue` | `days_behind_commit > 0` |
| How many items slipped due date last quarter | `gold_baseline` *or* `gold_completion` | **two different questions** — see below |
| Full history of PPM-123 | `gold_value_change` | `change_narrative` ordered by `changed_at` |
| How many moved to done in the last 30 days | `gold_completion` | `completed_date >= current_date() - 30` |
| Which initiatives are less than 25% complete | `gold_initiative` | `pct_complete < 0.25` |
| Which projects were rebaselined more than once | `gold_issue`, `gold_baseline` | `rebaseline_count > 1` |

"Slipped" is two questions in the same words, and they get different names so
neither can be served by accident:

* **`due_date_pushed`** — the date moved out. `gold_baseline`, rows with
  `shift_days > 0` in the quarter. This is rebaselining.
* **`missed_due_date`** — the date passed without delivery. `gold_completion`
  where `completed_at > plan_end_date`, plus `gold_issue` where `is_overdue` and
  not done. This is lateness.

A portfolio can look perfect on the second and terrible on the first, which is
precisely the pathology "variance to committed baseline" exists to catch.

---

## 12. Cost

Gold is small relative to silver. The expensive things are already paid for
upstream.

* `gold_issue`, the dimensions and the marts are projections and joins over
  `silver_issue_current` — issue-count sized, refreshed incrementally where the
  source is a streaming table.
* `gold_issue_lineage` is four self-joins plus a link join over the issue count.
  Cheap, and bounded — it does not grow with ingestion history.
* `gold_status_interval` and `gold_value_change` recompute over
  `silver_issue_change`, so they grow with the number of *changes*. Same size
  class as their source, and the same advice: fine at hundreds of thousands of
  issues, revisit beyond.
* `gold_issue_daily` is the one that grows without bound, at (portfolio issues ×
  days). Restricting it to the six portfolio roles is what keeps that in the
  millions rather than the billions. Build it as a materialized view first — it
  is reproducible from `silver_issue_scd2_changelog`, which is worth more than
  the compute — and switch to an append-per-day streaming table if it starts to
  hurt.

A change to `conf/gold.yml` is a full refresh of gold, and only of gold. Nothing
in bronze or silver reads it, so no Jira calls are repeated and no Auto Loader
checkpoint resets.

---

## 13. What is built, and what is left

All 24 datasets are built, in one pipeline, with table comments written for Genie.
`tests/test_gold_model.py` checks the model resolution and every generated
expression; `tests/test_gold_pipeline.py` executes all six pipeline modules with a
stubbed runtime and asserts the published set is exactly what `schema.py` declares.
Neither needs Databricks.

What is left, in the order it is worth doing:

**1. Confirm the vocabulary in `conf/gold.yml`.** The status names, the approval
value lists and the project keys were written against the model as described. Three
queries settle all of it:

```sql
SELECT status_name, count(*) FROM main.bronze.silver_issue_current
WHERE  project_key IN ('PPM','ARB') GROUP BY 1 ORDER BY 2 DESC;

SELECT DISTINCT prf_approval, fd_approval, eab_approval
FROM   main.bronze.silver_issue_current WHERE project_key = 'PPM';

SELECT check_name, sum(issue_count) FROM main.bronze.gold_model_exception
GROUP  BY 1 ORDER BY 2 DESC;
```

**2. Settle the six definitions in §8.** Each has a working default; each moves
history when it changes.

**3. Bring `uat.yml` and `prd.yml` up to `dev.yml`'s field set.** Gold cannot
resolve its dates or gates in either environment until that is done, and it says
so in 13 error rows rather than failing.

**4. Column comments.** Table comments are in; column comments are the highest-
leverage text left for Genie (§10.1) and want an `ALTER TABLE … ALTER COLUMN …
COMMENT` pass driven off one dictionary, so the text is versioned with the code.

**5. The Genie space.** Six tables (§10.2), the synonym instructions, and the
sixteen questions in §11 as a versioned benchmark set.

---

## 14. Runbook

Table names below assume the default `jira.gold_schema` (empty), which puts gold
in the same schema as bronze and silver. With a gold schema configured, read
`main.gold.*` instead.

**A portfolio tile is missing work.** Check coverage first:

```sql
SELECT lineage_status, count(*) FROM main.bronze.gold_issue_lineage GROUP BY 1;
SELECT * FROM main.bronze.gold_coverage ORDER BY complete_pct;
```

`no_paper` and `unmodelled` are the two that shrink a portfolio view.

**A new issue type appeared and nothing counts it.**

```sql
SELECT * FROM main.bronze.gold_model_exception
WHERE  check_name = 'unmodelled_issue_type' ORDER BY issue_count DESC;
```

Add it under the right role in `conf/gold.yml` and full-refresh gold.

**Every paper reads as `unscheduled`, or the funnel is one bucket.** The status
names in `conf/gold.yml` do not match the site's. `unknown_status` lists the real
ones with counts, which is the list to paste back into `funnel:`.

**Health looks wrong on one issue.** `health_reason` says which clause fired.
If it says nothing fired and the issue is visibly late, check
`plan_end_date_source` — the role's date precedence may be resolving a column
that is NULL on that issue.

**A number changed and nobody deployed.** `policy` thresholds and the three
definition switches in §8 move history. `_gold_built_at` on `gold_issue` and
`model_version` in the config are what tie a number to the rules that produced
it; bump `model_version` on every semantic change, the way `mapping_version`
works in silver.

**Genie answers a question with the wrong table.** Almost always two tables that
could both plausibly serve it. Narrow the space (§10.2) before touching the
prompt.

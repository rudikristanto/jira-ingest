# The `extract` syntax

`conf/<env>.yml` maps a Jira custom field to a silver column. `field_id` says
*which* field; `type` and `extract` say **which part of its value, read as
what** — because a Jira custom field is rarely a scalar. It is an option object,
or a list of them, or a rich-text document, and the column you want is one piece
of that.

```yaml
- name: approval_status          # the silver column
  type: string                   # its Spark type
  sources:
    - projects: ["*"]            # where the rule applies
      field_id: customfield_10678
      extract: "$.value"         # which part of the field's value
      # effective_from / effective_until  # optional: when the rule applies
```

Five keys, and only these five. Anything else is ignored, with an
`unknown_source_key` warning naming the key you probably meant — a misspelled
`effective_untill` leaves the rule unbounded and looks exactly like a correct
file. The two bounds are a half-open window `[from, until)` over the payload's
`_extracted_at`, and omitting both means always, which is what every example
below means. [silver.md §2.6](silver.md) is the migration they exist for.

Resolution happens in Python when the pipeline graph is built, so an `extract`
compiles to one expression over `payload` — plus a comparison against the bronze
`_extracted_at`, where the rule is bounded — and standardisation stays a
projection: no joins, no UDFs, nothing evaluated per row that was not decided up
front. [silver.md §2](silver.md) covers the file as a whole and the four
precedence rules; this is the value-shape half.

**Contents**

1. [The seven shapes](#1-the-seven-shapes) — a worked example per Jira value shape
2. [The grammar](#2-the-grammar) — paths, the wildcard rule, `adf_text`, types
3. [NULL, absent, and unparseable](#3-null-absent-and-unparseable) — what each scenario does with missing data
4. [What is rejected](#4-what-is-rejected)
5. [Checking your work](#5-checking-your-work)

---

## 1. The seven shapes

Every example below is live in `conf/dev.yml`, with UAT and production ids in the
other two files. The JSON is what the field looks like inside `payload:fields`.

| # | Jira sends | `type` | `extract` |
|---|---|---|---|
| 1 | one option object | `string` | `$.id` and `$.value` — two columns |
| 2 | a list of option objects | `array<string>` | `$[*].id` and `$[*].value` |
| 3 | a rich-text document | `string` | `adf_text($.content)` |
| 4 | `"2027-12-31"` | `date` | *(none)* |
| 5 | `"2026-08-15T22:30:00.000+0300"` | `timestamp` | *(none)* |
| 6 | `"NNAA"` | `string` | *(none)* |
| 7 | `5` | `bigint` | *(none)* |

### 1.1 A single option → id *and* value

Single-select, radio button, and every other field whose value is one option:

```json
"customfield_10678": {
    "id": "10496",
    "self": "https://abc.atlassoam.net/rest/api/3/customFieldOption/10946",
    "value": "Pending"
}
```

```yaml
- name: approval_status_id
  type: string
  sources:
    - projects: ["*"]
      field_id: customfield_10678
      extract: "$.id"

- name: approval_status
  type: string
  sources:
    - projects: ["*"]
      field_id: customfield_10678
      extract: "$.value"
```

```sql
try_variant_get(payload, '$.fields.customfield_10678.id',    'string')  AS approval_status_id
try_variant_get(payload, '$.fields.customfield_10678.value', 'string')  AS approval_status
```

Two canonical names on one field id is legal — precedence rule 3 — **because
they read different sub-paths**. Two rules reading the *same* sub-path would be
ambiguous and get a warning row.

Take both halves, not one. The `value` is what a person recognises and what
changes the day somebody renames the option in Jira; the `id` is what survives
that rename, so it is the one to group and join on. A dashboard built on `value`
alone silently splits its history in two the first time "Pending" becomes
"Pending approval".

> **`id` stays `string`.** It looks like a number and Jira sometimes writes it as
> one, but option ids are opaque, and a `bigint` column turns any non-numeric one
> into NULL rather than an error. Same reasoning as the ids in `silver_issue_*`
> — see [silver.md](silver.md), "Why the ids are still STRING".

> **The `self` URL is deliberately not extracted.** It embeds the site hostname,
> so it differs between environments for the same logical field. It is still in
> `payload` if you need it.

### 1.2 A list of options → two arrays

Multi-select, checkboxes, labels-style pickers, cascading selects:

```json
"customfield_10129": [
    { "id": "...", "self": "...", "value": "..." },
    { "id": "...", "self": "...", "value": "..." }
]
```

```yaml
- name: affected_system_ids
  type: array<string>
  sources:
    - projects: ["*"]
      field_id: customfield_10129
      extract: "$[*].id"

- name: affected_systems
  type: array<string>
  sources:
    - projects: ["*"]
      field_id: customfield_10129
      extract: "$[*].value"
```

```sql
filter(transform(try_variant_get(payload, '$.fields.customfield_10129', 'array<variant>'),
                 x -> try_variant_get(x, '$.id', 'string')),
       v -> v IS NOT NULL)                                        AS affected_system_ids
```

`$[*]` is the array boundary: everything before it locates the array, everything
after it is read from each element. The declared type must be `array<...>`, and
the element type is what each plucked value is cast to.

Query it with `array_contains` or `explode`:

```sql
SELECT issue_key, s.col AS system
FROM   main.bronze.silver_issue_current
       LATERAL VIEW explode(affected_systems) s;
```

> **The two arrays are not safe to zip by position.** An element missing the key
> is dropped rather than left as a NULL hole (§3.2), so an option object with no
> `value` makes `affected_systems` one shorter than `affected_system_ids` and
> every pairing after it wrong. If you need genuine (id, value) pairs, explode
> the raw array out of `payload` instead.

### 1.3 Rich text → the prose inside it

The Atlassian Document Format. A description, an acceptance-criteria field, any
"Paragraph (rich text)" custom field:

```json
"customfield_11229": {
    "content": {
        "attrs": { "localId": "..." },
        "content": [
            { "text": ".....Test123...", "type": "..." }
        ],
        "type": "doc",
        "version": 1
    }
}
```

```yaml
- name: acceptance_criteria
  type: string
  sources:
    - projects: ["*"]
      field_id: customfield_11229
      extract: "adf_text($.content)"
```

`adf_text` takes a plain path to **the document node** — here `$.content`,
because this field wraps it; `adf_text($)` when the field *is* the document,
which is the more common shape.

The compiled expression is large: a fixed-depth tree walk that collects every
text leaf in document order, trims the fragments, drops the empties and joins
them with a single space. Abbreviated to two levels, it is

```sql
nullif(concat_ws(' ', filter(transform(
  concat(array_compact(array(coalesce(D:text, D:attrs.text))),
         coalesce(flatten(transform(D:content,
                    n0 -> concat(array_compact(array(coalesce(n0:text, n0:attrs.text))),
                                 …))),
                  CAST(array() AS ARRAY<STRING>))),
  w -> trim(w)), w -> w <> '')), '')
```

**Why not a path.** `$.content.content[0].text` returns `.....Test123...` for the
sample above and is wrong in general, because a path reaches a fixed position and
ADF splits text on every change of formatting. `The build **must** pass` is three
text nodes, not one; a bulleted list is a node per bullet, three levels down; a
table is five. The path form gets you the first fragment of the first paragraph
and nothing else, which looks right on the field somebody tested it against.

Three things worth knowing about the walk:

- **It is depth-bounded at 8** (`ADF_MAX_DEPTH` in `silver/fieldmap.py`). SQL has
  no recursion, so the walk is unrolled when the graph is built. Eight covers a
  text node inside a paragraph inside a table cell inside a row inside a table,
  with room over. Text below that is not collected.
- **Mentions, emoji and status lozenges are included.** They are not text nodes —
  they carry their words in `attrs.text` — so both are read. A mention comes
  through as `@Fred`, an emoji as `:warning:`.
- **Nothing else is.** An image, an attachment card and an embedded link
  contribute nothing; the link's *anchor text* does come through, because that is
  an ordinary text node with a mark on it.

The document is still whole in `payload` when the markup matters:

```sql
SELECT payload:fields.customfield_11229 FROM main.bronze.silver_issue_current;
```

### 1.4 A date

```json
"customfield_15473": "2027-12-31"
```

```yaml
- name: contract_end_date
  type: date
  sources:
    - projects: ["*"]
      field_id: customfield_15473
```

```sql
try_to_date(try_variant_get(payload, '$.fields.customfield_15473', 'string'))  AS contract_end_date
```

Via the string form on purpose, and **never widened to a timestamp** — a date
field has no time component, and a `timestamp` column invents a midnight in some
timezone that reporting will then group by.

### 1.5 An instant

```json
"customfield_14567": "2026-08-15T22:30:00.000+0300"
```

```yaml
- name: maintenance_window_at
  type: timestamp
  sources:
    - projects: ["*"]
      field_id: customfield_14567
```

```sql
coalesce(try_to_timestamp(<text>, "yyyy-MM-dd'T'HH:mm:ss.SSSZ"), try_to_timestamp(<text>))
```

**The `+0300` is the whole reason for that format string.** Jira renders every
timestamp in the API user's timezone with an offset, and casting the VARIANT
straight to TIMESTAMP drops it — so every value lands shifted by the token
owner's offset, consistently, which is exactly the kind of wrong that looks fine.
The `coalesce` falls back to a plain parse so a field that arrives without an
offset still resolves. Same treatment as `created_at` and `updated_at`; see
[jira-api-pitfalls.md](jira-api-pitfalls.md).

### 1.6 A string

```json
"customfield_10234": "NNAA"
```

```yaml
- name: change_code
  type: string
  sources:
    - projects: ["*"]
      field_id: customfield_10234
```

```sql
try_variant_get(payload, '$.fields.customfield_10234', 'string')  AS change_code
```

No `extract`: the field's value *is* the column.

> `conf/dev.yml` maps this example to `customfield_10237` rather than
> `customfield_10234`, only because `customfield_10234` is `story_points` in
> `conf/uat.yml` and `tests/test_fieldmap.py` refuses an id that appears in two
> environment files — a shared id is nearly always a conf file that was copied
> and not re-checked.

### 1.7 A number

```json
"customfield_14557": 5
```

```yaml
- name: escalation_level
  type: bigint
  sources:
    - projects: ["*"]
      field_id: customfield_14557
```

```sql
try_variant_get(payload, '$.fields.customfield_14557', 'bigint')  AS escalation_level
```

`bigint` for whole numbers, `double` for anything that can be fractional —
`story_points` is `double` because half-points exist. `int` is available and
rarely worth it: the narrower type buys nothing and turns a value past 2^31 into
NULL. A number Jira happened to quote (`"5"`) casts fine either way.

---

## 2. The grammar

### 2.1 Paths

An `extract` is `$` followed by any number of segments:

| Segment | Means |
|---|---|
| `.key` | that key of an object |
| `[0]` | that element of an array, by position |
| `[*]` | **every** element of an array |

They combine freely — `$.value`, `$[*].id`, `$.content.content[0].text`,
`$.a.b[*].c` — and a bare `$` means the whole value, the same as omitting
`extract`.

Everything except `[*]` compiles into the VARIANT path Spark already understands,
so a path with no wildcard costs exactly one `try_variant_get`.

### 2.2 The wildcard rule

**A path selects one value, unless it crosses an array with `[*]`, and then it
selects one per element.** That is the entire type rule:

| `[*]` count | `type` must be | Compiles to |
|---|---|---|
| none | a scalar or temporal type | one `try_variant_get` at the path |
| one | `array<T>` | `filter(transform(…))` over the array |
| two or more | — | rejected (`multiple_array_wildcards`) |

`array<T>` also accepts a path with no wildcard, when the value at that path is
itself a JSON array — `$.value` on a field that nests its list one level down.

Two wildcards would mean flattening an array of arrays into one column. The only
Jira shape that actually wants that is a document, and `adf_text` does it
properly — to any depth, rather than to exactly two.

### 2.3 `adf_text`

```yaml
extract: "adf_text($)"            # the field is the document
extract: "adf_text($.content)"    # the document is under a key
```

The argument is an ordinary path with no `[*]`, since it has to select a single
node. The column must be `string`. §1.3 covers what it collects.

### 2.4 Types

| | |
|---|---|
| Scalar | `string`, `bigint`, `int`, `double`, `boolean` |
| Temporal | `date`, `timestamp` |
| Array | `array<>` of any scalar |

Deliberately small. Every one of these has an unambiguous `try_variant_get`
spelling, and a type nobody can spell wrong is worth more than a type system that
covers every Jira shape. There is no `struct` and no `map`: a column that needs
one is two canonical fields (§1.1), or a `payload` path.

The declared type is what the column is **whether or not the mapping resolves**.
A canonical field that resolves nowhere still publishes `CAST(NULL AS <type>)`,
so a query written against silver keeps parsing after a promotion.

---

## 3. NULL, absent, and unparseable

The part that decides how much you can trust a NULL.

**Every expression this file generates is a `try_` form.** Nothing here can fail
an update: not a field the site does not have, not an option where a number was
declared, not a date in the site's locale. They all produce NULL. That is the
right trade at this layer — one odd custom field must not stop thirty tables
publishing — but it means a NULL is *three* different facts wearing the same
face:

```
NULL in a canonical column
  ├── the key was absent from `fields` entirely
  ├── the key was there, with JSON null
  └── the value was there and did not fit — wrong shape, wrong type, bad path
```

The column alone cannot tell them apart. §3.5 is the ladder that can.

Both of the first two happen routinely. The extractor asks for `fields: ["*all"]`,
so Jira returns every field **applicable to that issue** — unset ones as `null`,
and fields not on that issue type's configuration are simply not there. Two
issues in one project can legitimately differ in which keys exist.

### 3.1 Per shape

| Shape | Field absent, or JSON `null` | Present but the path misses | Present but the wrong type |
|---|---|---|---|
| 1 — option, `$.value` | NULL | NULL — *per column*, so `$.id` can resolve while `$.value` does not | a bare string where an object was expected: `$.value` finds nothing → NULL |
| 2 — list, `$[*].value` | **NULL array**, not empty | element without the key is **dropped** | not an array (a single object) → the `array<variant>` cast fails → NULL |
| 3 — `adf_text` | NULL | NULL | a plain string instead of a document → no text nodes → NULL |
| 4 — `date` | NULL | NULL | unparseable → NULL; **a full timestamp truncates** (§3.3) |
| 5 — `timestamp` | NULL | NULL | unparseable → NULL; **a date becomes midnight** (§3.3) |
| 6 — `string` | NULL | NULL | see §3.4 — an object does **not** become NULL |
| 7 — number | NULL | NULL | `"NNAA"` → NULL, silently |

### 3.2 Arrays keep the distinction the scalars lose

`transform` over a NULL array is NULL, so:

| Jira sent | Column |
|---|---|
| key absent, or `null` | `NULL` |
| `[]` | `[]` — empty array |
| `[{...}, {...}]` | two elements |

"Never set" and "set to nothing" stay distinguishable, which they are not for a
scalar. Test with `IS NULL` and `size(col) = 0` respectively — and note that
`size(NULL)` is `-1`, not `0`.

Within an array, an element that lacks the plucked key is **dropped** rather than
becoming a NULL hole — hence the warning in §1.2 about zipping two arrays by
position.

### 3.3 Dates and timestamps convert quietly across the boundary

Neither of these is an error, and neither produces NULL:

- **A datetime in a `date` column** — `"2026-08-15T22:30:00.000+0300"` declared
  `date` — parses to `2026-08-15`. The date is taken **as written**, so an instant
  at 00:30 +0300 records the local calendar day, not the UTC one.
- **A date in a `timestamp` column** — `"2027-12-31"` declared `timestamp` — fails
  the offset-aware parse, falls through the `coalesce` to the plain one, and lands
  as `2027-12-31 00:00:00` in the **session** timezone.

Declare the type the field actually holds. `silver_field_mapping_error` flags the
mismatch as a `type_mismatch` warning when Jira's own field metadata disagrees.

### 3.4 A scalar type over an object does not give you NULL

The trap worth knowing. Declaring

```yaml
- name: approval_status
  type: string
  sources:
    - projects: ["*"]
      field_id: customfield_10678     # no extract
```

does not produce NULL and does not produce `Pending`. Casting a VARIANT **object**
to STRING yields its JSON text, so the column fills with

```
{"id":"10496","self":"https://…","value":"Pending"}
```

on every row. It looks populated, it is never NULL, and no check fires —
`type_mismatch` never flags `string`, because `string` is the correct declaration
for a dozen other Jira shapes. The `extract` is what makes it prose. Same trap on
a rich-text field, where the JSON is an entire ADF document.

### 3.5 Which NULL is it?

In order — each step rules out the one above:

**1. Did the mapping resolve at all?**

```sql
SELECT project_key, field_id, effective_from, effective_until, is_current_rule,
       resolution, shadowed_by, sql_expression
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'approval_status'
ORDER  BY project_key, effective_from NULLS FIRST;
```

`resolution = 'unmapped'` — no rule covers this project. `'shadowed'` — another
canonical field claimed the id here, and the column is NULL *by design*
(precedence rule 2); `shadowed_by` names it. The grain is (project, **window**),
so a field whose rule was bounded has a row per side of its cutover: add
`AND is_current_rule` for the one answer that applies to what Jira holds now, or
read the whole timeline — an `unmapped` row *between* two others is a NULL band
rather than a NULL column.

**2. Is the mapping wrong?**

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error
ORDER  BY severity, check_name;
```

| `check_name` | Means |
|---|---|
| `unknown_field_id` | a rule **in force now** names an id this site does not have — an id carried over from another environment. Every row NULL. An *expired* rule naming a field the site has since dropped is `retired_field_id` at `info`, which is what a finished migration looks like |
| `unknown_project` | the rule is scoped to a project Jira does not have, or the token cannot see. Every rule scoped to it is dead. |
| `uncovered_window` | two rules with a band of observation time between them that neither covers — NULL for exactly that band, and nothing else ([silver.md §2.6](silver.md)) |
| `type_mismatch` | declared `double`, Jira says `option`. The cast returns NULL rather than failing |
| `unsupported_extract`, `multiple_array_wildcards`, `adf_text_needs_string` | the `extract` did not compile; the column is a typed NULL everywhere (§4) |

**3. Did *this issue* have a value?** The payload is the arbiter, and it is what
separates the "absent or null" half from "present but did not fit":

```sql
SELECT issue_key,
       NOT is_variant_null(payload:fields.customfield_10678) AS jira_had_a_value,
       approval_status
FROM   main.bronze.silver_issue_current
WHERE  approval_status IS NULL AND project_key = 'ABC';
```

A row with `jira_had_a_value = true` and a NULL column is the interesting case:
the field was populated and the extraction did not reach it. Wrong sub-path,
wrong type, or a shape that changed.

**4. Look at the value.** `payload` carries the verbatim object, so the answer is
one query away:

```sql
SELECT issue_key,
       payload:fields.customfield_10678            AS raw,
       typeof(payload:fields.customfield_10678)    AS shape
FROM   main.bronze.silver_issue_current
WHERE  approval_status IS NULL AND project_key = 'ABC'
LIMIT  20;
```

### 3.6 NULL in the history table

`silver_issue_scd2_states` hashes the tracked columns into `state_hash` to decide
"a distinct state" — `silver_issue_scd2` is a projection over it and hashes
nothing of its own — and NULL is hashed as a value in its own right, with a
marker that is not the empty string, so `assignee_display_name` going from unset
to `''` is a real version.

A field going NULL is therefore a version like any other, which is what you want:
somebody clearing an approval status is an event. What is *not* distinguishable
there, again, is a value cleared in Jira from a value the extraction stopped
reaching — so a mapping change that breaks an `extract` writes a version on every
issue it touches. Read `silver_field_mapping_error` after every mapping change,
before the next refresh, and bump `mapping_version`.

---

## 4. What is rejected

An `extract` the grammar does not recognise is a **configuration error**, caught
when the graph is built rather than passed through to Spark to fail at runtime.
Nothing raises: the column is published as a typed NULL and the reason goes to
`silver_field_mapping_error`.

| `check_name` | Fires when | Example |
|---|---|---|
| `unsupported_extract` | the string is not a path or an `adf_text(…)` call | `$..value[?(@.x)]` |
| `multiple_array_wildcards` | two or more `[*]` | `$[*].content[*].text` |
| `extract_returns_array` | one `[*]` but a scalar `type` | `type: string`, `extract: "$[*].id"` |
| `adf_text_needs_string` | `adf_text` with a non-string `type` | `type: array<string>`, `extract: "adf_text($)"` |
| `unsupported_type` | a `type` outside §2.4 | `struct<a:int>` |
| `ambiguous_claim` | two canonical fields read the same sub-path of one field, in windows that overlap | warning; both columns publish the same value |

Why not raise: the failure this guards against is a promotion to production that
quietly blanks six dashboards, and the useful artefact then is a list of what
broke — not a pipeline that refused to start while the rest of the layer, which
was fine, also stopped.

---

## 5. Checking your work

**Before deploying** — the grammar, the precedence rules and all three conf files
are pure Python in the wheel, so this needs no workspace and takes a second:

```bash
python tests/test_fieldmap.py
```

It fails on an `extract` that does not compile, a type that is not supported, a
canonical name present in one environment file and not another, and a field id
that appears in two of them.

**Prototype the expression first.** `silver_field_mapping.sql_expression` is the
exact SQL the pipeline runs, so it can be pasted into a SQL editor over
`bronze_issues` — a much faster loop than a pipeline update, and the only
practical way to eyeball an `adf_text` column against real documents:

```sql
SELECT payload:key::string AS issue_key,
       <paste sql_expression here> AS candidate
FROM   main.bronze.bronze_issues
WHERE  payload:fields.customfield_11229 IS NOT NULL
LIMIT  50;
```

**Adding a field is one entry in all three `conf/*.yml`**, each with that
environment's own id. Then deploy and **full-refresh both `AUTO CDC` targets**:
`silver_issue_current`, where a new column otherwise arrives NULL on every row
already merged, and `silver_issue_scd2_states`, where the mapping feeds the state
digest and a stale one leaves the SCD2 row set wrong rather than one column NULL.
The other silver tables are materialized views and pick the change up on the next
update. An edit that adds no column at all needs the same refresh — moving a
rule's `field_id`, or bounding it with a window, changes the *value* of a column
on rows already merged.

**After deploying**, `silver_field_mapping_error` empty is the healthy state, and
the field's own rows in `silver_field_mapping` say what it resolved to per
project, and per window where a rule is bounded.

---

## See also

- [silver.md](silver.md) — the mapping file as a whole, the precedence rules, the
  observability tables, and what the issue tables publish
- [queries.md](queries.md) — VARIANT access patterns for everything the mapping
  has *not* named
- [jira-api-pitfalls.md](jira-api-pitfalls.md) — timestamp offsets, timezone
  handling, and the rest of what Jira's API does that surprises people
- `src/jira_lakehouse/silver/fieldmap.py` — the parser, the SQL builders, and the
  resolver that turns a field's rules into a timeline of windows
- `tests/test_fieldmap.py` — the grammar, the seven shapes and both sides of a
  cutover, as assertions

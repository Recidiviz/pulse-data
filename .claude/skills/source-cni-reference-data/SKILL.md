---
name: source-cni-reference-data
description: >
  Source and draft a state's CNI reference data, the known_organizations.yaml
  and acronyms.yaml glossary that the extraction prompts use, from the state's
  own case notes, its raw-data lookup tables, and public sources. Produces the
  two YAML files, a per-entry incidence and provenance table, and a before/after
  validation run. Use when a state's CNI reference data is empty or thin (for
  example right after configure-cni-source), when someone asks to "hydrate",
  "fill in", or "source" known entities, known organizations, abbreviations,
  acronyms, or a glossary for a state, or when they ask where an existing entry
  came from.
---

# Source CNI Reference Data

Each state with CNI extractors has two reference-data files under
`recidiviz/documents/config/reference_data/{state_code_lower}/`:

- `known_organizations.yaml` lists organizations that appear often in the
  state's notes, each with an `organization_type` and optional `aliases`.
  Extractor prompts that use known organizations group them by type and tell
  the model how to treat each group.
- `acronyms.yaml` lists abbreviations and their expansions, merged on top of
  `reference_data/shared/acronyms.yaml`.

The glossary exists to help the **configured extractors**, so an entry earns
its place only if it bears on what at least one of them extracts. Today those
are the housing, employment and payment collections, but the set changes as
collections are added. Always start from what is actually configured (Step 1)
rather than from a fixed list of topics.

This skill builds both files from evidence, so every entry can be traced to how
often it appears in the notes and where its meaning comes from. It draws on
three states' glossaries:

- **US_CO:** housing organizations in
  [#97438](https://github.com/Recidiviz/pulse-data/pull/97438), employers in
  [#98283](https://github.com/Recidiviz/pulse-data/pull/98283), acronyms in
  [#108524](https://github.com/Recidiviz/pulse-data/pull/108524), and the
  WAGEES fix in
  [#113991](https://github.com/Recidiviz/pulse-data/pull/113991).
- **US_IX:** [#111500](https://github.com/Recidiviz/pulse-data/pull/111500),
  whose description has a good "left out" section.
- **US_AZ:** [#112244](https://github.com/Recidiviz/pulse-data/pull/112244),
  whose PR comments hold a full incidence-and-sources table and a validation
  report.

## Rules that apply throughout

- **The state's IE/DA confirms the glossary.** Always tag in the
  implementation engineer and data analyst for the state to confirm that the
  known organizations and acronyms are correct before the PR merges. Note
  counts and public sources show that an entry is plausible; the people who
  know the state's data and practice confirm that it is right. Ask the user
  early who they are, and remind the user again at the end (Step 12).
- **Never query US_ME or US_CA data.**
- **Note text stays in the session.** Read note excerpts to confirm meanings,
  but never write note text, person IDs, staff names or document IDs into
  YAML, commit messages, the PR, or a PR comment. `pulse-data` is public.
  The provenance table carries only organization names, acronyms, aggregate
  counts and public URLs.
- **Show the sourcing plan before running anything** (Step 2) and wait for
  the user's go-ahead.
- **Present review material as tables, not prose.** The user reviews entries
  one by one; a table with counts, type, source and strength per row is what
  they want.
- **Ask before committing or pushing.**

## Step 1: Gather inputs and the extractor scope

Ask for these, one at a time, unless the conversation already settled them:

1. **State code** (e.g. `US_IX`).
2. **Which branch the files belong on.** Often the state's extractor PR from
   `configure-cni-source`, or a fresh branch off `main` when the state's
   extractors are already merged. Work in its own worktree, named
   `{state_code_lower}_cni_reference_data`, so the user's current checkout
   isn't touched.
3. **Which document collection and project** to read from. Default to the doc
   store the state's extractors read (`input_document_collection_name` in
   `extractor_collections/*/{state_code_lower}/extractor.yaml`) in
   `recidiviz-staging`.

Then work out the scope, without asking:

- List `recidiviz/documents/config/extractor_collections/*/{state_code_lower}/`
  to see which extractors the state has.
- For each, read the `reference_data:` block of the collection's
  `collection.yaml`. It says whether the prompt uses known organizations,
  acronyms, or both, and how each `organization_type` is described to the
  model. A collection with no `known_organizations` block (payment, today)
  only benefits from acronyms. Summarize this for the user as a table of
  extractor, reference data used, and what kinds of entities matter to it.
- Read each `extractor.yaml`'s `document_metadata_filter_query_template`. The
  glossary should be sourced from the same window the extractors process (90
  days in every state so far).
- Read `recidiviz/documents/extraction/models/reference_data/organization_type.py`
  for the current `OrganizationType` values and descriptions, and
  `reference_data/shared/acronyms.yaml` so you don't duplicate shared entries.
- Skim the other states' reference-data files for entry style.

## Step 2: Propose the sourcing plan

Write the plan as a short message and wait for approval. Adapt this template
to the state:

1. **Repo, no data access.** Raw-data docs under
   `recidiviz/ingest/direct/regions/{state_code_lower}/raw_data/` for lookup
   tables that name offices, locations, programs or providers (AZ used
   `DPP_OFFICE_LOCATION`, `LOOKUPS` and `DOC_PR_PROGRAM`). Ingest mappings,
   task-eligibility criteria and Workflows views for acronyms the team has
   already decoded.
2. **BigQuery note text, this state only, the extractors' window.** Count
   candidate acronyms and organization names across every note in the window,
   by notes and by people. Read excerpts around each candidate to confirm its
   meaning. (Idaho instead read 200 sampled notes and then counted mentions
   across the window; counting first finds more candidates for the same
   effort.)
3. **Existing extraction results, if the state's extractors already run in
   staging or production.** The model has already pulled organization names
   out of the notes, so the results tables give a ready-made candidate list
   and show where the model is getting an organization wrong (Step 3b). Skip
   this for a state whose extractors are still `LOCAL_ONLY`, like AZ was; it
   has no results tables.
4. **Public web, only to confirm candidates already found in the notes.** The
   agency's policies and forms, organizations' own sites, licensing and
   accreditation directories (CARF, the NPI registry, state health-plan
   provider lists), and partner lists of state-funded programs (CO used the
   WAGEES partner list). A public list alone is never a reason to add an
   entry.
5. **People and internal docs.** Search Drive and Notion for an existing
   glossary. Ask the user who the state's IE and DA are, so they can review
   the draft, and whether a trusted tester can also confirm uncertain
   acronyms; CO confirmed CRES, IOV, PPI and ROR with a trusted tester.

State the window's actual date range: check the doc store's newest
`document_update_datetime` first. In AZ the newest note was weeks old, so the
"90-day" window really covered about five weeks.

## Step 3: Count candidates in the notes

Build a temp table of the window once, then run every count against it. Keep
SQL in scratchpad files and run them with `bq query --use_legacy_sql=false <
file.sql`; save outputs as CSV in the scratchpad, not the repo.

```sql
CREATE TEMP TABLE notes AS
SELECT m.person_external_id, c.document_contents_id, c.document_text
FROM (
  SELECT DISTINCT person_external_id, document_contents_id
  FROM `recidiviz-staging.{state_code_lower}_document_store_metadata.{doc_collection_lower}`
  WHERE document_contents_id IS NOT NULL
    AND DATE(document_update_datetime) >= DATE_SUB(CURRENT_DATE('US/Eastern'), INTERVAL 90 DAY)
) m
JOIN `recidiviz-staging.{state_code_lower}_document_contents.{doc_collection_lower}_document_contents` c
USING (document_contents_id);

SELECT COUNT(DISTINCT document_contents_id) AS notes,
       COUNT(DISTINCT person_external_id) AS people
FROM notes;
```

Then candidate queries against `notes`. Scale the people thresholds below to
the state's volume; they suited AZ's roughly 9,000 notes, and a state with
100,000 notes in the window (IX) can afford higher ones.

- **Acronyms.** All-caps tokens of 2 to 7 characters:
  ```sql
  SELECT token, COUNT(DISTINCT document_contents_id) AS notes,
         COUNT(DISTINCT person_external_id) AS people
  FROM notes, UNNEST(REGEXP_EXTRACT_ALL(document_text, r'\b[A-Z][A-Z0-9&]{1,6}\b')) AS token
  GROUP BY token HAVING people >= 25
  ORDER BY notes DESC LIMIT 400;
  ```
- **Organization-shaped phrases.** Capitalized phrases ending in words that
  name the kinds of organizations the configured extractors care about. For
  housing and employment that means words like House, Home, Living, Recovery,
  Shelter, Mission, Center, Ministries, Staffing, Labor, Services, Health,
  Behavioral, Treatment, Clinic, Inn, Motel, Lodge, Manor, Haven, Foundation,
  Program and Transitional. Add suffixes when a new extractor needs other
  kinds of organizations. Keep phrases with at least about 5 people.
- **Phrases after topic cues.** Text after cues each extractor's topic uses:
  "resides at", "living at", "approved to reside at", "placed at",
  "admitted to", "RESIDENCE:" for housing; "employed at", "works at",
  "hired by", "EMPLOYER:" for employment; payee or program names after "paid
  to" or "owes" for payment. This catches organizations the suffix pattern
  misses. Keep phrases with at least about 4 people.

Join the office and location lookup tables
(`{project}.{state_code_lower}_raw_data_up_to_date_views.{FILE_TAG}_latest`)
to decode office codes exactly. Expect notes to use codes the table doesn't
have (AZ notes write BCRPO and YRPO where the table has BCPO and YUMP). Those
get Weak sourcing unless something else confirms them.

## Step 3b: Mine existing extraction results (states already running)

When the state's extractors write to
`{project}.{state_code_lower}_document_extraction_results`, use the
materialized tables there as a second candidate source. List the dataset with
`bq ls` to see what exists; each configured extractor has a top-level table
and one table per array field. The name columns today are:

| Table | Name column | Columns that show how the model read it |
|---|---|---|
| `case_note_housing_info_materialized` | `temporary_housing_name` | `housed_type`, `temporary_housing_type`, `primary_status` |
| `case_note_employment_info_employers_materialized` | `employer_name` | `employment_type`, `self_employed`, `job_title` |
| `case_note_payment_info_payments_materialized` | none | `payment_type` (useful for spotting misread fee acronyms) |

Read the extractor's `collection.yaml` for the current fields rather than
trusting this table; it changes as collections change.

Count each extracted name by notes and people over the same window, and
record how the model classified it:

```sql
SELECT
  temporary_housing_name,
  COUNT(DISTINCT document_contents_id) AS notes,
  COUNT(DISTINCT person_id) AS people,
  COUNTIF(temporary_housing_type = 'sober_living') AS as_sober_living,
  COUNTIF(temporary_housing_type = 'transitional_program') AS as_transitional,
  COUNTIF(temporary_housing_type = 'treatment_program') AS as_treatment,
  COUNTIF(primary_status = 'in_custody') AS as_custody
FROM `recidiviz-staging.{state_code_lower}_document_extraction_results.case_note_housing_info_materialized`
WHERE temporary_housing_name IS NOT NULL
  AND DATE(document_update_datetime) >= DATE_SUB(CURRENT_DATE('US/Eastern'), INTERVAL 90 DAY)
GROUP BY temporary_housing_name
HAVING people >= 5
ORDER BY notes DESC;
```

Run the same shape for `employer_name`, grouped by `employment_type`. The
results are useful in three ways:

- **Candidates the text search missed.** Names that don't end in a telltale
  word, like Realcovery or Tribe, show up here directly.
- **Spelling variants for `aliases`.** Group near-identical names (case,
  punctuation, "Inc", a dropped "The") and check them against the notes.
- **Where an entry would help most.** A name the model types inconsistently
  (split across sober living, transitional and treatment), a housing or
  treatment provider that shows up as an employer, or a funder or program
  extracted as an employer, as WAGEES was in CO, is a strong candidate for an
  entry or a prompt fix.

Treat this as a list of candidates, not as evidence of what a name means. The
extracted names are model output; confirm each one in the notes (Step 4), and
remember that results produced after a glossary already existed reflect that
glossary. Only names come out of this step. Acronyms still come from the note
text.

## Step 4: Confirm each candidate in context

For each candidate worth keeping, pull up to 5 excerpts of about 90
characters on each side, chosen deterministically:

```sql
WITH terms AS (SELECT t FROM UNNEST(['COS', 'CTC', ...]) t),
hits AS (
  SELECT t,
    REGEXP_EXTRACT(REPLACE(document_text, '\n', ' '),
                   CONCAT(r'(.{0,90}\b', t, r'\b.{0,90})')) AS snip,
    ROW_NUMBER() OVER (PARTITION BY t ORDER BY FARM_FINGERPRINT(document_contents_id)) AS rn
  FROM terms JOIN notes ON REGEXP_CONTAINS(document_text, CONCAT(r'\b', t, r'\b'))
)
SELECT t, snip FROM hits WHERE rn <= 5 ORDER BY t, rn;
```

Read the excerpts in the session only. Use them to settle:

- what an acronym expands to, and whether it means one thing everywhere;
- what role an organization plays for each configured extractor (a place
  people live, a program they attend, an employer, a payee, or more than one);
- which spellings and short forms the notes use, for `aliases`.

When an organization might play more than one role, count how its notes split.
Count the name near words for each role (for housing: reside, house, sober,
bed, rent; for employment: employ, work, job, pay, hired), and show the user
excerpts summarized by category before deciding. Idaho did this for the
Sheriff's Inmate Labor Detail: 459 of 608 notes had job words nearby.

## Step 5: Decide what goes in

### Leave out

- **Terms that don't bear on any configured extractor.** Drug-testing and
  alcohol-monitoring vendors (Averhealth in IX and AZ, SCRAM, Intoxalock),
  workforce programs (Idaho Department of Labor, AZ@Work), hospitals,
  resource-fair venues, referral-only listings, and record-check or
  prison-only codes. Recheck this list when a new extractor is configured;
  something left out for housing and employment may matter to it.
- **Terms the model already knows.** National brands and big employers with
  unambiguous names (IX left out Walmart and Micron; IX and AZ both dropped
  Goodwill). Acronyms with a standard meaning anywhere in the US (AZ dropped
  IOP, MAT, MVD, DCS and SOTP). These cost prompt length and add nothing.
- **Acronyms with more than one common meaning in the state's notes.** Idaho
  left out SOR (Sex Offender Registry in some notes, Stewards of Recovery in
  others) and CDA (mostly the city Coeur d'Alene). AZ left out SMC, which
  names different places in Mesa and Tucson.
- **Organizations no single type describes.** AZ removed All Things New, a
  sober living house whose residents also work for its cleaning business,
  because one `organization_type` would mislead either the housing or the
  employment prompt. When no current type fits at all (IX's SILD, Social
  Security benefits), list it for the user and ask whether a new
  `organization_type` is worth adding.
- **Terms you can't decode.** Idaho left out W.I.N, STAD and MGB.
- **Anything found only on the web**, not in the notes.

### When a glossary entry isn't enough

Some confusion needs a prompt instruction, not an entry. Colorado's WAGEES is
a grant program that funds partner organizations: officers write "working
with WAGEES" (not a job) and "WAGEES house" (a partner runs it). A single
typed entry couldn't say that, so the fix in #113991 explained WAGEES in the
state's `input_document_orientation` for each affected extractor and added
the partners as entries. Suggest this route when an organization is a funder,
umbrella or brand rather than an operator.

### Aliases

- Add an alias only when it can't mean something else in the state's notes.
  City and first names are the usual traps: IX has no "Phoenix" alias for
  Phoenix House or "Joe's" for Joe's House, and AZ has no bare "Mesa" for The
  Mesa House.
- Drop a short alias another organization also uses (AZ dropped "SRC" for
  Scottsdale Recovery Center because Sanctuary Recovery's homes go by SRC).
- Include misspellings the notes actually use (IX's "Lazaruz House" and
  "Maverick", CO's "Accent" for Ascent Health, AZ's "Sahuaro"). Use the
  organization's own spelling as `name`.
- Explain each deliberate omission in a one-line YAML comment above the
  entry, so the next editor doesn't add it back.

### Types

- Pick the `organization_type` whose prompt group says the right thing to
  every extractor that reads it, so reread each `reference_data:` block from
  Step 1. `residential_treatment` already tells the housing prompt to decide
  from context whether the person lives there, so a provider with both
  residential and outpatient programs belongs there (IX's Stewards of
  Recovery, AZ's Axiom Care). `nonresidential_program` tells the housing
  prompt it is not housing.
- Court-ordered or agency-run facilities people are confined to are
  `community_corrections`, so a current stay reads as custody (CO's county
  community corrections programs, IX's Ada County CTC, AZ's reentry centers),
  even when officers call them halfway houses. Confirm against the agency's
  own description.
- Type a business as `employer` when its name could be misread as something
  else (IX's Idaho Youth Ranch, a thrift-store employer that sounds like a
  youth program; Stinker Stores; Maverik) or when the employment extractor
  misses it. Don't type well-known employers.
- An entry typed as housing or treatment can still be someone's employer.
  CO's first glossary made the employment prompt drop a real job at an Oxford
  House; #98283 softened that prompt's wording. Check the employment results
  for this in Step 10.

### Expansions

- Prefer the agency's own wording from policy or forms over a guessed one.
  The AZ web check corrected TR from "Transition Release" to "Temporary
  Release".
- For technical terms, add a short parenthetical saying what the thing is, so
  the model can act on it: "Ethyl Glucuronide (urine test for alcohol)".
- An acronym can expand to an organization (IX's CTC). Keep the acronym entry
  and also list it as an alias of the organization, so both prompts get it.
- When an expansion is only inferred, say so in the review table and let the
  user decide whether to keep it or confirm it with the state.

## Step 6: Web-check the expansions and organizations

Run the web confirmation in a background subagent while you draft the YAML.
Give it the candidate list, the agency name, and the rule that it reports a
URL for each confirmation and says plainly when it found nothing. Expect some
agency sites to block automated fetches (corrections.az.gov did); record
those as "search snippet only".

The user may hand you URLs for organizations. Cite them as given and say you
didn't open them, unless you did.

## Step 7: Draft the files and the review table

Write both YAML files in the worktree, grouped by category with `# ---
Category ---` comment headers, following the style of the existing states:

```yaml
reference_data_type: known_organizations
entries:
  # --- Community corrections ---
  # Courts order people to live at the CTC as part of a sentence
  - name: "Ada County Sheriff Community Transition Center"
    organization_type: community_corrections
    aliases: ["CTC", "ACSO CTC", "Community Transition Center"]
```

```yaml
reference_data_type: acronyms
entries:
  # --- Fees and payments ---
  - acronym: FFR
    expansion: Fines, Fees, and Restitution
```

Then show the user one table per file, sorted by note count:

| Acronym | Expansion | Extractors it helps | Notes (window) | % of notes | Source | Strength |
|---|---|---|---|---|---|---|

| Organization | Aliases | Type | Extractors it helps | Notes (window) | % of notes | Source | Strength |
|---|---|---|---|---|---|---|---|

Count a note once if it contains the term or any alias as a whole word. Match
all-caps terms and aliases case-sensitively and other names
case-insensitively. Flag short codes whose counts are upper bounds because
they may match unrelated text.

Strength tiers:

- **Strong:** agency policy, statute, the state's own lookup table, an
  official public document, or confirmation from the state's IE/DA or someone
  at the agency.
- **Medium:** the organization's own website, a directory or accreditation
  listing, or a general (non-state) definition.
- **Weak:** inferred only from how the state's notes use the term.
- **Unverified / Conflicting:** no source found, or sources disagree. Call
  these out for the user to decide.

Follow the tables with three short lists: what you left out and why, open
questions for someone at the state agency, and type or alias decisions the
user should make.

## Step 8: Check the rendered prompts and run the tests

Render every configured extractor's prompt for the state and confirm the
entries land in the intended groups, and that removed entries no longer
appear:

```python
from recidiviz.common.constants.states import StateCode
from recidiviz.documents.extraction.llm_extractor_config_collectors import (
    collect_all_extractor_configs_by_state,
)

for name, config in collect_all_extractor_configs_by_state()[StateCode.US_XX].items():
    print(f"##### {name}")
    print(config.instructions_prompt)
```

Save that as a scratchpad script and run it with `uv run python` from the
worktree. Then run:

```bash
uv run pytest -q recidiviz/tests/documents/extraction/models/reference_data recidiviz/tests/documents/extraction/prompt_generation/llm_extractor_reference_data_generator_test.py recidiviz/tests/documents/extraction/models/llm_extractor_config_test.py
```

A duplicate `name` or `acronym`, or an unknown `organization_type`, fails here.

## Step 9: Commit, after the user approves

Commit only the two YAML files. If pre-commit hooks that call `uv run`
rewrite `uv.lock` (a local uv version mismatch), commit with `UV_FROZEN=1`
rather than skipping hooks, and restore `uv.lock` if it changed.

## Step 10: Validate with a before/after extraction

Offer to run the `run-cni-experiment` skill comparing the branch without the
glossary to the branch with it, for every configured extractor whose prompt
uses reference data. Without labeled golden eval sets, build the target set
from people whose notes mention glossary terms, stratified by entry group (for
example housing organizations, treatment organizations, outpatient
organizations, and acronyms for each extractor). IX used 50 people, AZ 25,
and CO's acronym check 20 people and about 250 notes.

Report changes split by whether the note mentions a glossary term. Changes in
notes without one are the run-to-run noise baseline (CO saw 14% of control
notes change in housing, against 32% of acronym notes). Trace each change in a
glossary note to a specific entry, and treat any wrong-way change caused by an
entry as a reason to fix or drop that entry. Check each extractor separately;
CO's glossary improved housing while making employment worse. Say plainly that
one run per side without labels is directional evidence.

### Review sheet for the user

After the runs, ask the user whether they want a Google Sheet to review what
changed. Don't create one without asking. If they say yes, follow Phase 5d of
`run-cni-experiment`: always make a new private sheet, titled
`CNI Glossary Validation: {STATE_CODE} ({YYYY-MM-DD})`, and set no sharing
permissions beyond the user's Drive defaults. Use one tab per extractor and
one row per changed document, plus the noise-baseline rows from notes without
a glossary term. Put these columns in order:

| Column | Notes |
|---|---|
| `document_contents_id` | SHA256 hash |
| `document_text` | The **full** note text, fetched from the document contents table, not an excerpt |
| `glossary_terms_matched` | The acronyms, organization names and aliases found in the note, or blank for a baseline row |
| `classification` | Better / Worse / Neutral / Noise, from your review |
| `claude_annotation` | One or two sentences tying the change to a specific entry, or saying why it isn't one |
| `{field}_before` | The extracted value without the glossary, one column per field |
| `{field}_after` | The extracted value with the glossary, next to its `_before` column |

Sort rows with a glossary term first, then baseline rows. Read the sheet back
and check the row count against the diff before sharing the link.

The sheet holds PII. Share its URL with the user, and if they agree, link it
from the PR comment as "requires data access". Never paste note text or
excerpts from it into the PR, a PR comment, or Slack.

## Step 11: Post the provenance table

Ask whether to post the incidence and sources tables as a PR comment. Post
only organization names, acronyms, counts, percentages and public URLs, with
a caveats section covering upper-bound counts, sites seen only as search
snippets, and codes that don't match the state's lookup table. When entries
change later, update that comment so it stays the record of where each entry
came from.

## Step 12: Get the state's IE/DA to confirm the glossary

Before the PR is marked ready to merge, remind the user to tag the state's
IE and DA on it to confirm that the known organizations and acronyms are
correct.

## Related skills

- [`configure-cni-source`](../configure-cni-source/SKILL.md) creates the empty
  reference-data files this skill fills.
- [`run-cni-experiment`](../run-cni-experiment/SKILL.md) runs the Step 10
  validation.
- [`sample-cni-documents`](../sample-cni-documents/SKILL.md) builds golden eval
  rows, which make a good home for ambiguous entries as unit cases.

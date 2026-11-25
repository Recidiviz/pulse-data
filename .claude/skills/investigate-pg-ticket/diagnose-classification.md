## Diagnosing Classification Issues

Classification tools are Workflows opportunities (in TN: annual
reclassification, custody level downgrade, initial classification, and special
custody level upgrade). Each user's form is prefilled from that opportunity's
record in `workflows_views`, which is the same data the front end reads. Almost
every classification ticket falls into one of three kinds:

- **Can't find the resident**: they're missing from the user's facility or
  unit, or from the tool entirely. This is the most common kind. Go to C-ii.
- **A question is prefilled wrong**: a score, an offense, a disciplinary, or a
  program completion on the form is wrong or missing. Go to C-iii.
- **Something else on the form or page is wrong**: a checklist or field is
  missing, or a download is broken. Go to C-iv.

For background on how questions become scores, read
`recidiviz/calculator/query/state/views/classification/CLAUDE.md` with
read_repo_file.

#### C-i: Find the live opportunity record

A state often has several versions of the same opportunity's record (e.g.
`..._2026_policy_record`, `..._2026_policy_v2_record`,
`..._2026_policy_v3_record`), and only some are live. Querying the wrong
version is the most common way to get this diagnosis wrong.

For US_TN, read
`.claude/skills/investigate-pg-ticket/us-tn-classification-opportunities.md` with
read_repo_file first. It names the live record for each opportunity, which
records are registered but not live, and which policy each form shows. Use the
record it names as live, and skip the query below unless the ticket mentions a
version that doc doesn't list.

For other states, find which versions users actually see:

```sql
SELECT c.opportunity_type, c.opportunity_record_view_name,
       COUNT(*) AS surfaced_events, MAX(DATE(e.event_ts)) AS last_seen
FROM `recidiviz-123.segment_events.frontend_surfaced_in_list_materialized` e
JOIN `recidiviz-123.reference_views.workflows_opportunity_configs_materialized` c
  USING (state_code, opportunity_type)
WHERE e.state_code = '<STATE_CODE>' AND e.product_type = 'WORKFLOWS'
  AND DATE(e.event_ts) >= DATE_SUB(CURRENT_DATE('US/Eastern'), INTERVAL 30 DAY)
GROUP BY 1, 2
ORDER BY 3 DESC
```

Use these events only to pick the record. They lag and differ from what users
saw in prod, so never cite them as evidence that a person or unit was or
wasn't shown to a user.

Use the classification opportunity with the most events that matches the
ticket (e.g. "annual" → annual reclassification). If an older version also
shows recent events, check both records for the person and say which one you
used. Name the record in the diagnosis.

#### C-ii: Can't find the resident

The tool lists residents under the facility and unit we currently have them
in, which is their **physical** location. Check where we have them:

```sql
SELECT person_id, facility_id, unit_id, custody_level, admission_date, release_date
FROM `recidiviz-123.workflows_views.resident_record_materialized`
WHERE state_code = '<STATE_CODE>' AND person_id IN (<PERSON_IDS>)
```

Then look at their recent housing and compartment history:

```sql
SELECT start_date, end_date_exclusive, facility, housing_unit, housing_unit_type
FROM `recidiviz-123.sessions.housing_unit_sessions_materialized`
WHERE state_code = '<STATE_CODE>' AND person_id IN (<PERSON_IDS>)
ORDER BY start_date DESC
LIMIT 10
```

```sql
SELECT start_date, end_date_exclusive, compartment_level_1, compartment_level_2,
       compartment_location_end
FROM `recidiviz-123.sessions.compartment_sessions_materialized`
WHERE state_code = '<STATE_CODE>' AND person_id IN (<PERSON_IDS>)
ORDER BY start_date DESC
LIMIT 5
```

Always check the state's latest raw bed assignment too, even when the sessions
look right. In TN, query `us_tn_raw_data_up_to_date_views.CellBedAssignment_latest`
(join `OffenderID` to `normalized_state.state_person_external_id` with
`id_type = 'US_TN_DOC'` in a subquery, and project only person_id) and compare
`ActualSiteID`/`ActualUnitID` to `RequestedSiteID`/`RequestedUnitID`. We list
TN residents under the **requested** unit, so when the two differ, the user is
looking under the actual unit and won't find them there.

Causes we have seen, roughly in order of frequency:

- **They're somewhere else right now**: a temporary medical stay, a transfer,
  or a move the user doesn't know about. Say where we have them, so the user
  can find them under that facility and unit.
- **The state's system has a stale or wrong entry**: our data matches the
  state's records, but those records are out of date (e.g. a move that was
  never entered, or a requested unit that doesn't match the actual unit).
  Name the unit we list them under, and recommend the user correct the entry
  in the state's system (in TN, update `RequestedUnitID` in TOMIS). Check raw
  `OffenderMovement` for recent moves too.
- **They're no longer incarcerated in our data**: a release, parole, or
  supervision period starts after their last incarceration session. Say what
  the latest movement was and when; a human should confirm with the user
  whether it's correct.
- **An ingest bug**: the raw data shows them in the facility but our
  sessions don't. Quote the raw row and the session that disagrees.

If they're in the resident record at the expected location but not in the
opportunity record from C-i, check `is_eligible`, `is_almost_eligible`, and
`ineligible_criteria` in the TES for that opportunity, as in the Workflows
path.

#### C-iii: A question is prefilled wrong

Query the person's row in the live record from C-i. The record has a
`form_information_q<N>_score` and `form_information_q<N>_notes` column for
each question on the form; the notes list the offenses, disciplinaries, or
programs that produced the score.

```sql
SELECT person_id, form_information_q<N>_score, form_information_q<N>_notes,
       form_information_calculated_total_score
FROM `recidiviz-123.workflows_views.<opportunity_record_view_name>`
WHERE person_id IN (<PERSON_IDS>)
```

Compare what's there to what the user says. Then:

- **The record matches what the user expects**: the data we send is right, so
  what the user sees differs because of the form itself. The two usual
  reasons are that someone edited the form by hand (the front end keeps
  edits; "Revert all edits" restores our prefill), or that the form was
  started before the data arrived. Say that the record is correct and these
  are the likely explanations. You can't see the form's edit history.
- **The record is wrong**: find where the question's value comes from. Read
  the record's file in
  `recidiviz/calculator/query/state/views/workflows/firestore/` and the
  state's shared form helpers (e.g. `views/workflows/us_tn/shared_ctes.py`) to
  find which score component or raw-data query feeds question N. If it's a
  score component, query its spans in
  `classification_score_components_<state_code>.<component>_materialized` and
  read its file in `views/classification/score_components/<state_code>/`.
  Look for an incident the state's `INCIDENT_FILTER` dropped
  (`classification_views.incarceration_incidents_classification_preprocessed`
  vs `sessions.non_dismissed_incarceration_incidents`), a lookback window
  that excludes the event, or a raw-data field the query doesn't read (e.g.
  a status in a second or third column). Quote the raw row that shows the
  missing value.

Before calling something a new bug, search the codebase and the ticket for a
known issue on the same question (e.g. TN's Q1/Q2 offense lists). If one
exists, say so and recommend the user edit the question by hand.

#### C-iv: Something else on the form or page is wrong

Most fields on the form come from `form_information_*` columns on the live
record, including eligibility checklists (e.g. TN's
`form_information_trustee_*` booleans for the trustee checklist). Check the
person's values for the fields the ticket is about:

- **The values are missing or wrong**: trace them through the record's file
  as in C-iii.
- **The values are present and correct**: the problem is in how the front end
  shows them, which you can't check. Say what the record contains and that
  the front-end team needs to look.

Problems with no data behind them, such as a downloaded file that won't open,
or a button or page error, aren't something the record can explain. Say that
plainly and recommend the front-end team look, rather than guessing at a data
cause.

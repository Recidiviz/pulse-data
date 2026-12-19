---
name: classification-violence-by-question-notebook
description: Build a research notebook that shows, for each question of a state's custody classification instrument, the share of assessments in each answer category that were followed by violence within 6 months next to each answer's points, with one table and one chart per question. Use when the user asks how each classification question relates to violence, wants violence rates by question category or score bucket, asks whether an instrument's points track violence, or runs this skill with a state code and instrument.
---

# Classification question vs. violence notebook

Builds one analysis notebook per state instrument. The query, rates, checks, chart and
findings table live in
`recidiviz/calculator/query/state/views/classification/analysis/violence_by_question/`;
read its module docstrings before starting.

Everything state-specific lives in the state's notebook, in one instrument cell that
defines `INSTRUMENT`. Don't add a module for it. Your job is the judgment the code can't
make: what each question's categories and no-span groups mean, their readable labels, the
score sheet mapping, and the findings prose. Use the helpers for the query, rates and
charts by default. When they can't express something the user needs, ask the user
whether to write that one-off SQL or chart in the notebook, or to extend the helpers
(and their tests in
`recidiviz/tests/calculator/query/state/views/classification/analysis/violence_by_question/`).

## Step 1: Gather the inputs

Ask with `AskUserQuestion`, one question per item, for anything the arguments don't give:

1. **State code.** Normalize to `US_XX`.
   - **US_ME and US_CA:** never query their data. Stop and tell the user. Continue only if they explicitly confirm.
   - **US_ID vs US_IX:** confirm which code the user means before querying.
2. **Instrument.** The `StateAssessmentType` (e.g. `RSLS`) and the `assessment_subtype` to analyze. Initial and reclassification forms score differently, so analyze one form per notebook. Check that `classification_views.data_optimized_classification_model_features` has rows for that state, type and subtype; it covers a state once its assessments set `assessment_decision` and its incidents set `is_violent`. If it has none, stop and tell the user which of the two the state's ingest is missing (the `classification-ingest-gaps` skill reports this).
3. **Where each question's answers live.** Don't guess; the user tells you. Either score components in `all_classification_score_components` (with points in a policy score table), or points stored in `state_assessment.assessment_metadata` keys. If there are no points anywhere, ask for them from the form.

## Step 2: Write the instrument

Write the notebook's instrument cell, defining one `QuestionViolenceInstrument` named
`INSTRUMENT`. Copy the instrument cell of the example notebook that matches where the
answers live: US_IX for score components, US_AZ for metadata points.
Give the cell its own imports so it runs on its own; the findings page script runs it.

**For each question,** read the SQL or table definition behind its answers before writing
its config, then set:

- **`number` and `title`**, as the form words them (the title without its number, e.g. "Prior felony severity").
- **For score components (`ScoreComponentAnswers`):**
  - `label_by_category`: a short readable label for every category the component declares.
  - `no_span_label`: what having no span means. Many components only create spans for some residents; for example, Q2 spans start on a recorded escape, so no span means the resident never escaped. Don't use a label that's literally true but misleading. Q3's no-span group includes people serving a high-severity felony now, so "No high severity felony" would be wrong; "No prior high-severity felony" is right. Put a one-line comment on each label saying where its spans start.
  - Leave `no_span_label` as None when every assessment has a span (age, a TES-backed eligibility question).
  - `drops_no_span`: when a no-span group is tiny or meaningless (e.g. one assessment with no current sentence), ask the user whether to drop it. If they say yes, set this, with a comment saying what it drops.
- **For metadata points (`MetadataScoreAnswers`):**
  - `answer_by_points`: the answer for each points value, from the score sheet or manual the user provides. When one points value covers several answers (e.g. prior severity crossed with years since the prior), give it a short label and put the full table in that section's markdown.
  - `is_blank_zero_points`: check what a blank score means before setting it. Compare it to the raw input (e.g. a blank age score against residents' actual ages) rather than assuming.

## Step 3: Build the notebook

Work in a worktree named `<us_xx>_<instrument>_question_violence_notebook`, branched from
`origin/main`. Follow `recidiviz/research/notebooks/CLAUDE.md` for placement and kernel.
Save the notebook as
`recidiviz/research/notebooks/<username>/US_XX_<instrument>_question_violence_rates.ipynb`.

Copy the cell layout of `recidiviz/research/notebooks/hsalas/US_IX_sls_question_violence_rates.ipynb`.
The user asked for this layout, so it replaces the notebooks guide's "## 1. Build the
dataset / ## 2. Findings" sections:

- **Title cell.** A `#` title, a one- or two-line description, and the sources.
- **`## 0. Setup`.** Markdown explaining anything about the outcome or blank scores the reader needs. Then one code cell with the imports, `QuestionViolenceRates`, `build_instrument_violence_rate_change_per_point`, `build_violence_per_point_df`, `plot_weight_vs_instrument_average` and `PROJECT_ID`.
- **`### The instrument`.** A short markdown cell saying what the instrument cell holds, then the instrument cell from Step 2.
- **The load cell.** It calls `INSTRUMENT.load_assessments(project_id=PROJECT_ID)` and prints the population and its violence rate.
- **One `## N. Q<N> <title>` section per question**, numbered by question. Optional markdown describing the answers, then a cell building `qN_rates = QuestionViolenceRates.from_assessments(...)` and displaying `qN_rates.rates_df`, then a cell calling `qN_rates.plot(include_assessment_counts=True, include_title=True)`. Both arguments are required. Set them to `False` only for a chart going on a slide, where the `n=` line under each rate and the title and date-range subtitle make it harder to read; the slide's own text should then name the question, population and period.
- **A final `## <N+1>. Points vs violence` section.** It computes `instrument_change_per_point = build_instrument_violence_rate_change_per_point(instrument=INSTRUMENT, assessments_df=assessments_df)`, prints it, and assigns and displays `violence_per_point_df = build_violence_per_point_df(question_violence_rates_list=[...], instrument_violence_rate_change_per_point=instrument_change_per_point)` over every question's rates. Copy the section's markdown from the US_IX notebook. The section ends with a markdown cell and a `plot_weight_vs_instrument_average(violence_per_point_df=violence_per_point_df, max_weight_shown=3)` cell, copied from the US_AZ notebook. The chart colors each question weight more (above 1.15x), good as is (0.85x to 1.15x), weight less (0x to 0.85x) or remove (0x or below). Raise `max_weight_shown` only if most bars would be cut off at 3x.

Run the notebook end to end:

```bash
uv run jupyter nbconvert --to notebook --execute --inplace <notebook>
```

In a sibling worktree without its own venv, prefix the command with
`PYTHONPATH=$PWD UV_NO_SYNC=1 UV_PROJECT_ENVIRONMENT=<main checkout>/.venv`. `PYTHONPATH`
makes the kernel import the worktree's `recidiviz` rather than the main checkout's.

Check that no cell has an error output. Don't commit unless the user asks. When a helper's
check raises, fix the instrument or tell the user what the data shows. Don't work around
the check.

## Step 4: Report

Reply with a link to the notebook and a table with one row per question: each category's
violence rate, and a one-line takeaway. Note which questions separate violence and which
don't, whether each question's points track its violence rates and its weight against the instrument's average point (Step 5's rule), and which
categories are too small to read.

## Step 5: Offer the findings artifact

Ask with `AskUserQuestion`:

- **Question:** "Should I write these findings up as a Claude artifact?"
- **Options:** "Yes, write up the findings", "No"

If the answer is No, stop.

If Yes, publish the findings as a Claude artifact with the `Artifact` tool, so the user
gets a private page they can share. Don't write a Google Doc.

**Format.** Follow the write-up format in the `notebook-to-google-doc` skill
(`.claude/skills/notebook-to-google-doc/SKILL.md`): its "Format" section for the
structure (a `#` title naming the subject, then `## Summary`, `## Background` and
`## Findings` with numbered `###` findings). Skip the rest of that skill. Within that
format:

- **One finding per question, in question order**, so finding 1 is Q1 and finding N is QN. Don't reorder by strength of signal.
- **Each heading states that question's finding with its numbers.**
- **Each finding interprets its row of the change-per-point table.** Always state the question's own change in violence rate per point, in percentage points, and its weight against the instrument's average point (`weight_vs_instrument_average`, written like "5.9x"). Then say what that means for its points: near 1x, they're about the right size; above 1x, each point carries more violence than the average point, so the question should get more points; below 1x, fewer. Compare with the instrument average, not with another question. Say it plainly: e.g. "Each point on this question goes with 4.5 percentage points of violence, 5.9x the instrument's average point, so age should score more points." A negative value means the points go to the group with less violence; say so. When a question's scored answers are too small to read, still give its numbers but say the data can't support them. Call out answers that score more points but have lower violence.
- **Each finding gets a table and its chart.** Generate the table with `qN_rates.to_html_table()`, which captions it with the population and period. The chart follows the table.
- **The Summary names which questions separate violence and which don't, and which questions' points track violence and which don't.**
- **The Summary always ends with the change-per-point table.** Build it from the notebook's `build_violence_per_point_df(...)` call, with three columns: the question (`question`), the change in violence rate per point (`violence_rate_change_per_point`) in percentage points to two decimals (e.g. 0.004681 becomes "0.47 pp"), and the weight against the instrument average (`weight_vs_instrument_average`) to one decimal with an "x" (e.g. "5.9x"). One row per question, in question order. Above it, state the instrument's change in violence rate per point of total score, and explain the goal in a sentence or two: every point should be worth about the same on every question, so 1x means a question's points are about the right size, above 1x it should get more points, and below 1x fewer.
- **The Summary closes with the weight chart.** After the change-per-point table, add a paragraph that names the four groups and their cutoffs, says which questions fall in each, and says which bars are cut off at `max_weight_shown`. Then show `weight_vs_instrument_average.png`. Build each group's list of questions from `PointWeightRecommendation.for_weight`, not by hand.
- **The Background states the violence definition**, that categories are recomputed from our data rather than read off the submitted form, and how to read the chart's two axes.
- **The Background links to the code.** End it with a link to the notebook's PR (`gh pr view --json url` on the notebook's branch). If the branch has no PR, link to the branch on GitHub instead (`https://github.com/Recidiviz/pulse-data/tree/<branch>`), and push it first if it isn't on the remote.
- **Leave out claims from earlier analyses.** Every number comes from the page script.
- **Every comparison in the prose has a check in the build script.** A ranking ("the most common answer"), a direction ("falls at every step as age rises"), a size ("about half") or a "no higher than" claim each get an assertion over the numbers, so a wrong sentence fails the build instead of being published. Keep those assertions next to the sentence they back.
- **An explanation names the code behind it, or comes out.** A sentence that says why a rate looks the way it does (e.g. "eligibility requires no countable DOR, so part of this gap is the Q5 signal") must come from code you read: the score component, criteria or incident filter that defines it. Name that file in a comment next to the sentence in the build script. If you can't point to the code, drop the sentence rather than guess.

**Charts.** Export the charts with `export_chart_pngs(notebook_path=..., output_dir=...,
file_names=[f"q{n}_violence_by_category.png" for n in ...] + ["weight_vs_instrument_average.png"])` into a folder in the
scratchpad, never in the repo. The commit hook clears notebook outputs, so rerun the
notebook first if it has none. Publish them with the page through the `Artifact` tool's
`files` input and reference them by that relative path in `<img>` tags.

**Building the page.** Run the `Artifact` tool's quickstart first and follow the page
guidance it returns. Generate the HTML with a short script in the scratchpad that
runs the notebook's instrument cell (read the notebook's JSON, find the cell defining
`INSTRUMENT`, and `exec` it), loads the assessments, and builds each `QuestionViolenceRates`,
rather than writing numbers by hand, so every number in the page traces to the same code
as the notebook. Reply with the
artifact link, and the window and population the numbers cover.

The page should be readable by anyone at Recidiviz. The `Artifact` tool publishes pages as
private and can't change who has access, so tell the user to open the page's Share menu
and share it with Recidiviz. Reviewers following the PR link can't open the page until
they do.

To fix the page later, republish the same file path, which keeps the link. Don't publish a
new artifact for a fix.

## Related files

- `recidiviz/calculator/query/state/views/classification/analysis/violence_by_question/`: the shared helpers.
- `recidiviz/research/notebooks/hsalas/US_IX_sls_question_violence_rates.ipynb`: the reference notebook (US_IX RSLS reclassifications, score components).
- `recidiviz/research/notebooks/hsalas/US_AZ_custody_reclass_question_violence_rates.ipynb`: the reference for answers stored in `assessment_metadata` (US_AZ CU reclassifications).
- `recidiviz/research/notebooks/CLAUDE.md`: notebook placement and kernel conventions.
- `.claude/skills/notebook-to-google-doc/SKILL.md`: the write-up format the step 5 artifact follows.

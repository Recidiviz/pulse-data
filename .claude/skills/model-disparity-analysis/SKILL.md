---
name: model-disparity-analysis
description: Diagnose demographic subgroup disparities (race, gender, age, etc.) in a risk/classification model's predictive performance - subgroup AUC gaps, per-feature drivers, population composition, calibration checks, and remediation experiments. Use when the user asks to check a model for bias, disparity, fairness, or subgroup performance gaps, or asks "does this model perform worse for X group".
---

# Skill: Model Disparity Analysis

## Overview

This skill diagnoses whether a fitted (or fittable) risk/classification model
performs differently across demographic subgroups, figures out *why* if it
does, and tests whether feature-level fixes actually close the gap.

**Core principle, learned the hard way on the MI classification model**: don't
assume. The choice of fitting method (OLS vs. logistic vs. ridge vs. GBM)
usually doesn't change a disparity finding at all. And removing or downweighting
the features most associated with a gap can make the gap *worse*, not better,
if those features are also the model's strongest overall predictors. Every step
below is a measurement, not a guess - report numbers, don't reason your way to
a conclusion without running it.

**Reference implementation**: this workflow was built and iterated on live in
`recidiviz/research/notebooks/opinney/mi_model_method_comparison.py` (race and
gender disparity in the MI security classification model) and written up in
`recidiviz/research/notebooks/opinney/mi_race_gap_memo.md`. Use these as a
concrete template - copy the structure, not the MI-specific SQL/formula.

## Prerequisites

- A model formula (or fitted model) predicting a binary/continuous outcome, and
  the population it should be evaluated on.
- A **temporally out-of-sample evaluation population** if one exists (e.g. a
  "current population" cut), not just a random train/test split - disparities
  found only in-sample are less trustworthy for a model that will run on future
  cohorts.
- A demographic column to group by (race, gender, age bucket, etc.) that isn't
  currently a model input (or if it is, be explicit about that).
- BigQuery access via `pandas_gbq` / application-default credentials. Check
  `gcloud auth application-default print-access-token` before kicking off a
  multi-minute pull - if expired, ask the user to run
  `gcloud auth application-default login` interactively (you cannot do this
  for them).

## Workflow

### Step 0: Build one standalone, rerunnable script

Prefer a plain `.py` script over a notebook for this (e.g.
`recidiviz/research/notebooks/<user>/<model>_disparity_analysis.py`), runnable
end-to-end with `uv run python -m recidiviz.research.notebooks.<path>`. This
matters because you will rerun the whole thing repeatedly as you iterate -
notebooks make that slower and harder to diff.

Structure it as: `query_c0()` → `clean_variables()` → population-flag builder
→ model fitting function(s) → diagnostic functions → `main()` that calls all of
them in order and prints results. Keep every diagnostic as a standalone
function that takes the cleaned dataframe and returns a `pd.DataFrame` - this
makes it trivial to reuse the same diagnostic for a second demographic
dimension later (see Step 3).

**Gotcha - hardcoded demographic defaults**: if the SQL query currently filters
to one value of the demographic column you're about to analyze (e.g. `WHERE
sex = "MALE"`), search the cleaning code for places that hardcode the *other*
value as a constant (e.g. `df["is_female"] = False`). This is a common pattern
when code was written for an already-filtered population - it will silently
produce wrong labels the moment you remove the filter to include the other
group. Fix it to use the real queried column before trusting any result.

**Gotcha - rank-deficient design matrix**: if the model formula has
interaction terms like `<var>:<flag>` where `<var>` is only ever nonzero for
one level of `<flag>` (e.g. a review-only feature interacted with
`is_initial`), one side of that interaction is a structurally all-zero column.
OLS's pinv-based solver tolerates this silently; logistic/MLE-based fits raise
`Singular matrix` on the exact same design. Fix by replacing `<var>:<flag>`
with plain `<var>` for those specific terms - verify the fix is a no-op for OLS
first (fitted values should differ by ~1e-12, not more) before relying on it
for other methods.

### Step 1: Does the fitting method matter?

Before touching the demographic question, check whether method choice changes
anything: fit the same formula via OLS, logistic regression, and (if there's
reason to suspect multicollinearity - check VIF) ridge-regularized logistic. A
GBM/tree fit on the *un-interacted* base features makes a good "how much
headroom is a linear form leaving on the table" diagnostic ceiling, but isn't
itself a deployable candidate if the production score has to be a linear SQL
formula. If all methods land within noise of each other on overall AUC, that's
useful context: the disparity work below is about the feature set and
population, not the estimator.

### Step 2: Baseline subgroup calibration - the gate

For each demographic group, compute: n, actual outcome rate, mean predicted
score, and AUC, evaluated on the held-out/current population. This is the
gate: if AUC is close across groups (differences within noise for the smaller
group's sample size), say so and stop - not every demographic dimension has a
gap, and finding none is itself the useful result (this is what happened for
gender in the MI analysis, in contrast to a real ~0.04 AUC gap by race).

### Step 3: If a gap exists, diagnose before remediating

Three diagnostics, all evaluated on the same held-out population:

1. **Per-feature univariate AUC by group** - for each raw input feature, its
   AUC alone (that one column vs. the outcome), computed separately per group.
   Sort by `max - min` across groups. A feature whose univariate AUC drops
   sharply for one group is a candidate driver of the aggregate gap - but check
   direction: gaps that all point the same way compound in the composite model,
   while gaps pointing in different directions can cancel out (this is why
   gender showed real per-feature differences but no aggregate gap, while race
   showed a real aggregate gap - nearly every flagged feature favored the same
   group).
2. **Population composition by group** - group size, outcome base rate, and
   mean value of every candidate feature, plus any categorical composition
   (age mix, assessment-type mix, etc.) that could mechanically explain part
   of the gap without any feature losing predictive power.
3. **Score-decile calibration by group** - bin the *combined population* into
   score deciles (not separately per group), then compare mean predicted vs.
   actual outcome rate by group within each decile. This distinguishes a
   *calibration* problem (systematic over/under-prediction within a score
   band) from a pure *discrimination/ranking* problem (calibration looks fine
   per decile, but AUC still differs) - they call for different fixes.

### Step 4: If pursuing remediation, test every fix - don't assume

For each candidate fix, refit (or rescore) and report **overall AUC and the
subgroup gap together in one table** - never just the gap alone, since a fix
that closes the gap by making the model worse for everyone isn't a fix.
Candidates worth trying, in order of narrowness:

1. **Feature-specific**: clip outliers on the flagged feature (sweep a couple
   of caps), split a combined feature into its components, or drop one
   component.
2. **Set-level**: identify every feature above some univariate-gap threshold
   (e.g. `max - min >= 0.05`), then (a) shrink their fitted coefficients by a
   sweep of factors (1.0 → 0.0), and separately (b) refit the whole model from
   scratch without them, letting the remaining features' coefficients
   reallocate. Do both - they can behave very differently, since (a) purely
   removes information while (b) lets other features compensate.

**Do not stop at the narrow fix if it does nothing.** In the MI case, every
feature-specific fix left the gap unchanged within noise, and the set-level
experiment revealed *why*: those features were the model's strongest overall
predictors, so shrinking or removing them cut accuracy for everyone and made
the *relative* gap worse, not better. That's a real, useful, and
non-obvious finding - report it plainly rather than searching for a fix that
"should" work.

### Step 5: Write it up with numbers, not just conclusions

A stakeholder-facing memo should carry the same weight as the analysis: use
`recidiviz/research/notebooks/opinney/mi_race_gap_memo.md` as a template. Lead
with a TL;DR of concrete findings (not method descriptions), include the actual
gap-summary tables, and give at least one fully worked concrete example (e.g.
"group A averages 1.73 of this count vs. 1.37 for group B, but each unit is
less predictive for group A - AUC 0.69 vs. 0.74"). If the user wants a
shareable version, publish the memo as an Artifact (load the `artifact-design`
skill first) in addition to saving the markdown file next to the analysis
script.

## Operational notes

- BQ queries against large classification tables can take minutes. Run them
  with `run_in_background: true` and check back via `TaskOutput`/
  `ScheduleWakeup` rather than blocking - don't poll faster than the query
  could plausibly finish.
- Refitting the same formula many times (clip sweep, set-level shrink sweep) is
  cheap once the dataframe is in memory - it's the initial BQ pull that
  dominates runtime. Structure experiments to reuse one query.
- Never query Maine or California data without explicit user confirmation
  (see root CLAUDE.md).

## Related

- Template script: `recidiviz/research/notebooks/opinney/mi_model_method_comparison.py`
- Template memo: `recidiviz/research/notebooks/opinney/mi_race_gap_memo.md`
- [Cleanup Jupyter](../cleanup-jupyter/SKILL.md) - if the analysis starts life in a notebook before being converted to a script

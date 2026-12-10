---
name: classification-elastic-net-model
description: Build a research notebook that fits an elastic-net logistic regression on only the answers to a state's classification questions, scales it to a whole-point score of at most 100, and compares how well it (Reweight) sorts held-out residents by risk of future violence with Recidiviz's Naive model and the state's current assessment score (Status-quo), overall and by sex. Use when the user asks to retrain or refit the classification model with a state's question categories, to compare a Reweight or Naive score with the Status-quo instrument, or runs this skill with a state code and instrument.
---

# Classification elastic-net model notebook

Builds one notebook per state instrument, in the shape of
`recidiviz/research/notebooks/hsalas/US_IX_sls_elastic_net_classification_model.ipynb` (the
example), then offers to publish its findings as a Claude artifact. It builds on
`classification-violence-by-question-notebook`: that skill shows how each question relates to
violence; this one asks whether reweighting the questions sorts residents better.

## Names and wording

Use these names in every label, heading, note and artifact. Give the full name once at the top,
then the short one:

| Short name | Full name | What it is |
|---|---|---|
| Reweight | Reweight of `<State>` Assessment | This notebook's elastic net on the instrument's answers. |
| Naive | Recidiviz Naive Model | The previous data-optimized model (`data_optimized_score`), on state-agnostic features. |
| Status-quo | Status-quo `<State>` Assessment | The instrument's score (`assessment_score`), the baseline for every comparison. |

The score comparisons and charts label the score columns with these names through
`score_labels.SCORE_LABELS`, so the notebook never relabels their output.

Describe results as how well each score sorts residents by risk of future violence, never as
violence a score "leaves" or "keeps out". Put numbers in terms a stakeholder can picture, e.g.
"Of the residents Status-quo places in Minimum, X% have a violent incident within 6 months; of
those Reweight places there, Y%."

## Required helpers

Every modeling step calls the package
`recidiviz/calculator/query/state/views/classification/analysis/elastic_net_model/` (tests in
the matching `recidiviz/tests/...` directory). **Never reimplement any of it in the notebook**:
no one-hot encoding, fitting, standardizing, folds, point scaling, interaction columns or
resampling loops of your own. If a step needs something the package lacks, ask the user whether
to add it there, with a docstring and a test. Read each helper's docstring before calling it.

| Module | Helpers | Steps |
|---|---|---|
| `model_dataset` | `add_assessment_scores`, `add_is_male_flag`, `add_span_categories`, `build_model_dataset` → `ModelDataset` (`.training`, `.holdout`, `.training_and_holdout_rows`, `.split_summary`, `.subset`, `.with_group_interactions`) | 2–7 |
| `elastic_net_fit` | `fit_elastic_net` → `ElasticNetFit` (`.predict_probabilities`), `cross_validated_aucs_by_group`, `pooled_pick_cost_by_group` | 4, 6, 7 |
| `whole_point_scorecards` | `WholePointScorecards.from_fit`, `.score`, `points_against_instrument`, `plot_points_against_instrument` | 5, 7 |
| `score_labels` | `SCORE_LABELS`, `score_label`, the score column constants | 6, 7 |
| `score_comparison` | `compare_aucs`, `holdout_and_training_aucs`, `auc_and_reduction_by_group`, `plot_roc_curves`, `custody_level_max_scores`, `violence_rates_by_custody_level`, `custody_level_table`, `where_baseline_curve_is_lower_by_group` | 6, 7 |
| `cumulative_violence_rate_curve` | `CumulativeViolenceRateCurve`, `plot_cumulative_violence_rate_curves` | 6, 7 |

Use the modules' column-name and group constants instead of retyping strings, and keep the
`DEFAULT_*` grids and seeds unless step 4's grid-edge error forces a wider grid. The notebook
doesn't call scikit-learn directly. If a cell needs more
than a few lines of logic, add a tested helper to the package instead.

## Step 1: Gather the inputs

Ask with `AskUserQuestion`, one question per item, for anything the arguments don't give:

1. **State code**, as `US_XX`. Never query US_ME or US_CA data unless the user explicitly confirms. Idaho is always `US_IX`.
2. **Instrument:** the `assessment_type` and `assessment_subtype`. One subtype per notebook, since initial and reclassification forms score differently.
3. **Custody cutoffs:** `custody_level_max_scores(<policy module>.VIEW_BUILDER.score_guide)`, with the policy from `recommended_classification_spans/<state>/` (US_IX SLS: Minimum up to 6, Medium 7 to 19, Close 20 and up). If the policy has `score_guides_by_sex` or bands a subtotal, ask the user how to size the levels.
4. **Where each question's categories live.** Reuse the state's question-violence notebook if one exists, and say so. Otherwise ask for each question's table and column, how a row joins to an assessment, and where each category's points come from.

## Step 2: Check the state is covered

Query `classification_views.data_optimized_classification_model_features` and
`data_optimized_classification_model_scores` for the state and instrument. If either is empty,
stop: there is no Naive score and no shared split. Offer `/classification-ingest-gaps` for the
state instead of rebuilding either in the notebook.

## Step 3: Build the dataset

SQL only reads tables, each filtered on `state_code`, with no joins, and passes
`use_bqstorage_api=True`:

- the features view: `is_followed_by_violence`, `is_training_sample`, `assessment_score`, `sex`, and `prioritized_race_or_ethnicity` when comparing by race (not its state-agnostic features);
- the scores view: `data_optimized_score`;
- each question's spans, only for people with one of the instrument's assessments (for US_IX this cuts the read from about 2 minutes to 10 seconds).

In pandas:

- **Join each assessment to its previous score and category** with `add_assessment_scores`, `add_is_male_flag` and `add_span_categories`. They raise on an unscored assessment, an unexpected sex value or overlapping spans, and `add_span_categories` fills unmatched assessments with the no-span category. Keep these checks in the helpers, not the notebook.
- **Drop only what you document**, after asking the user, and print how many were dropped. The helpers keep one row per assessment, so the notebook needs no count check of its own.
- **`is_male`** comes from `add_is_male_flag`. It splits the evaluation and is not a feature of the first model.
- **Call `build_model_dataset`**, with each question's reference category (its lowest-points answer, or the no-span group when that's the form's default). It handles categorical answers only; for a continuous answer, ask the user before adding support to the package.
- **Use `is_training_sample` as the 70/30 split.** It hashes `person_id` and is the split Naive was fit on. Show `dataset.split_summary()`.

## Step 4: Fit the elastic net

Call `fit_elastic_net(dataset=dataset)`. When it raises because the pick is at a grid edge,
widen `inverse_penalties` past that edge and refit. Print the picked penalty, L1 share and how
many coefficients are 0.

## Step 5: Turn coefficients into whole points

Call `WholePointScorecards.from_fit(fit=..., max_score=MAX_SCORE)` (100 unless the user says
otherwise) and `.score(dataset=dataset)`.

- Report the base points, the possible range and the observed range.
- Show each nonzero answer's row of `points_against_instrument` (with the policy's `SCORE_TABLE`).
- Chart it with `plot_points_against_instrument`.
- Print answers with a 0 coefficient as "Found not to improve the model".

## Step 6: Compare on the holdout

- **Split the assessment frame** with `dataset.training_and_holdout_rows`, after adding Reweight's unrounded probability for every assessment with `predict_probabilities(dataset.features)`.
- **AUC table:** Reweight's points, its unrounded probability, Naive and Status-quo, from one `holdout_and_training_aucs` call on every assessment's scores with Status-quo as the baseline. Then print Reweight minus Naive from a second call with Naive as the baseline.
- **ROC chart** (`plot_roc_curves`) and **cumulative violence rate chart** (`plot_cumulative_violence_rate_curves`) for the three scores. Both take outcomes, a score frame and colors.
- **Under the cumulative chart:** `violence_rates_by_custody_level` with the cutoffs from step 1 (show `custody_level_table` for its combined rows), and `where_baseline_curve_is_lower_by_group`. Name levels (Minimum, Medium, Close), never percentiles: each sex is ranked on its own, since residents never share the other sex's facilities.

## Step 7: Compare by sex and race

- `auc_and_reduction_by_group` with Status-quo as the baseline, by sex, and by race when the user asks. Show every group's intervals; the smaller sex's are much wider. Subset to known groups first.
- A separate ROC chart and cumulative chart per sex, each with its count in the title, and each sex's custody-level and where-lower tables.
- **Penalty pick by sex:** `pooled_pick_cost_by_group(cross_validated_aucs_by_group(...))`, showing each sex's best pick alone, its AUC at the pooled pick, and the gap.
- **Sex interactions:** fit a second model on `dataset.with_group_interactions(...)`, score it with its two scorecards, and compare Reweight, Reweight with interactions, Naive and Status-quo for all, men and women, with the interactions' gain from `compare_aucs` per group with Reweight as the baseline.

## Step 8: Write the findings and run it

Follow `recidiviz/research/notebooks/CLAUDE.md`. Work in a worktree named
`<us_xx>_<instrument>_elastic_net_model` and save the notebook as
`recidiviz/research/notebooks/<username>/US_XX_<instrument>_elastic_net_classification_model.ipynb`,
with the example's sections: `## 0. Setup`, `## 1. Build the dataset` (`### 1.1` reads, `### 1.2`
joins, `### 1.3` dataset and split) and `## 2. Findings` with one `### 2.x` per finding. Each
finding heading states the finding with its numbers, and a markdown cell under each chart says
what it shows.

Run it end to end (in a sibling worktree, prefix with
`UV_NO_SYNC=1 UV_PROJECT_ENVIRONMENT=<main checkout>/.venv`):

```bash
uv run jupyter nbconvert --to notebook --execute --inplace <notebook>
```

Then check:

- No cell errored, and no code cell contains `LogisticRegression`, `StandardScaler`, `GroupKFold`, `get_dummies`, `default_rng`, `.choice(` or `np.percentile`.
- Every number in a heading or note comes from this run's outputs. After changing any setting, rerun and sweep them all.
- A gain called real has an interval that excludes 0; otherwise say it's within noise.
- An explanation names the code behind it, or comes out.
- Points that run against the form on fewer than about 30 assessments are named as too few to read.
- Every chart is free of overlapping titles, legends and labels.

Don't commit unless the user asks.

## Step 9: Report

Reply with a link to the notebook, the holdout AUC table overall and by sex, Reweight's and
Naive's gain over Status-quo with intervals, the score range, and the answers with the most
points. Name anything at the edge of noise.

## Step 10: Offer the findings artifact

Ask with `AskUserQuestion` whether to publish the findings as a Claude artifact. On Yes, follow
step 5 of `.claude/skills/classification-violence-by-question-notebook/SKILL.md` for the format,
the Background's PR link and sharing, with these differences:

- **One finding per `### 2.x` section**, in the notebook's order, each with its table and charts.
- **The Summary ends with one table, one row per score** (Reweight, Naive, Status-quo): holdout AUC, gain over Status-quo with its 95% interval, and violence rate in Minimum.
- **Charts:** export them with `export_chart_pngs` from `classification/analysis/violence_by_question/notebook_charts.py` into the scratchpad, one file name per chart in cell order; it raises if the notebook has a different number.
- **Numbers:** a scratchpad script builds the page from the executed notebook's stored outputs, never from typed numbers.
- **Every comparison in the prose has an assertion** in that script next to the sentence it backs, such as which score has the higher AUC, whether an interval excludes 0, or which score's Minimum has the lowest violence rate, so a wrong sentence fails the build.

## Related files

- The example notebook, above.
- `recidiviz/calculator/query/state/views/classification/analysis/elastic_net_model/`: the required helpers.
- `recidiviz/calculator/query/state/views/classification/metrics/data_optimized_classification_model_features.py`: the outcome, `assessment_score` and `is_training_sample`.
- `recidiviz/calculator/query/state/views/classification/metrics/data_optimized_classification_model.py`: Naive, a linear probability model fit in SQL.

# US_TN classification opportunities

Only the v2 version of each TN classification opportunity is live. The v1 and
v3 records still build daily in `workflows_views`, so never query them for a
ticket. Update this file when a version goes live or is retired.

| Ticket mentions | Live record | TES | Policy behind the form's scores |
| --- | --- | --- | --- |
| Custody level downgrade | `us_tn_custody_level_downgrade_2026_policy_v2_record` | `custody_level_downgrade_2026_policy_v2` | `reclassification_2026_policy_v2` |
| Special custody level upgrade | `us_tn_special_custody_level_upgrade_2026_policy_v2_record` | `special_custody_level_upgrade_2026_policy_v2` | `reclassification_2026_policy_v2` |
| Annual reclassification | `us_tn_annual_reclassification_review_2026_policy_v2_record` | `annual_reclassification_review_2026_policy` | `reclassification_2026_policy_v2` |
| Initial classification | `us_tn_initial_classification_review_2026_policy_v2_record` | `initial_classification_review_2026_policy` | `diagnostic_2026_policy_v2` |

Two things explain tickets that otherwise look like bugs:

- **The annual record's recommended level comes from the pre-2026 CAF policy**
  (`caf_policy`), not from the RCAF scores on the form, so the two can
  disagree. The upgrade TES also excludes people whose current custody level
  is already below their CAF recommendation.
- **Policy, record, and question versions are independent.**
  `reclassification_2026_policy_v2` scores Q2 with `rcaf_q2_v1`, not
  `rcaf_q2_v2`. To see which component feeds a question, read the policy file
  in `recidiviz/calculator/query/state/views/classification/recommended_classification_spans/us_tn/`.

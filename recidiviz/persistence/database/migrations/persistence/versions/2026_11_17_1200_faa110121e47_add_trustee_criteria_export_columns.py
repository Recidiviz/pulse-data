# pylint: skip-file
"""add_trustee_criteria_export_columns

Revision ID: faa110121e47
Revises: 9553eafb4573
Create Date: 2026-11-17 12:00:00.000000

"""
import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "faa110121e47"
down_revision = "9553eafb4573"
branch_labels = None
depends_on = None

NEW_COLUMNS = [
    "TrusteeFormVersion",
    "Trustee_Has10YearsOrLessRemaining",
    "Trustee_NotConvictedOfFirstDegreeMurder",
    "Trustee_NotServingForSexualOffense",
    "Trustee_NotConvictedOfViolentOffenseOr12MonthsInCustody",
    "Trustee_NotOnClinicalAlertStatus",
    "Trustee_NotOnLevelOfCare3Or4Or5",
    "Trustee_NoViolentFelonyConvictionPast5YearsIncarceration",
    "Trustee_NoEscapeFromMediumCloseMaxPast10Years",
    "Trustee_NoEscapeFromLowTrusteePast5Years",
    "Trustee_NoAssaultiveDisciplinaryWithSeriousInjuryLast5Years",
    "Trustee_NoDetainersOrWarrants",
    "Trustee_NoPendingFelonyCharges",
    "Trustee_NoPendingImmigrationActions",
    "Trustee_NoAssaultiveDisciplinaryWithSeriousInjuryOver5YearsAgo",
    "Trustee_NotScoredHighForViolence",
    "Trustee_Has7YearsOrLessRemaining",
    "TrusteeOutcome",
    "TrusteeAnnexOutcome",
    "TrusteeDenialNotes",
    "TrusteeNotesForWarden",
    "Warden_TrusteeApproved",
    "Warden_AnnexApproved",
    "ContractMonitor_TrusteeApproved",
    "AC_TrusteeApproved",
]


def upgrade() -> None:
    for column_name in NEW_COLUMNS:
        op.add_column(
            "us_tn_caf_edits", sa.Column(column_name, sa.String(), nullable=True)
        )


def downgrade() -> None:
    for column_name in reversed(NEW_COLUMNS):
        op.drop_column("us_tn_caf_edits", column_name)

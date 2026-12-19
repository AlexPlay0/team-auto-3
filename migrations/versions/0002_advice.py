"""P8: предложения и отдельные окончательные решения.

Revision ID: 0002
Revises: 0001
"""
from alembic import op
import sqlalchemy as sa

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "report_proposals",
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("report_id", sa.String(32), sa.ForeignKey("reports.id"), nullable=False),
        sa.Column("advice", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("report_id", name="uq_report_proposal_report"),
    )
    op.create_table(
        "proposal_decisions",
        sa.Column("proposal_id", sa.String(32), sa.ForeignKey("report_proposals.id"), primary_key=True),
        sa.Column("choice", sa.String(6), nullable=False),
        sa.Column("comment", sa.Text(), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("choice IN ('accept', 'reject')", name="ck_proposal_decision_choice"),
        sa.CheckConstraint("length(trim(comment)) > 0", name="ck_proposal_decision_comment"),
    )


def downgrade() -> None:
    op.drop_table("proposal_decisions")
    op.drop_table("report_proposals")

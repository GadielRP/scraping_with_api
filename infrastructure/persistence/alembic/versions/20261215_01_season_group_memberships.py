"""Store the primary standings group for a participant in a competition edition."""

from alembic import op
import sqlalchemy as sa

revision = "20261215_01"
down_revision = "20261209_01"
branch_labels = depends_on = None


def upgrade():
    op.create_table(
        "competition_season_group_memberships",
        sa.Column("competition_id", sa.Integer(), sa.ForeignKey("competitions.competition_id"), primary_key=True),
        sa.Column("season_id", sa.Integer(), sa.ForeignKey("seasons.id"), primary_key=True),
        sa.Column("participant_id", sa.Integer(), sa.ForeignKey("participants.participant_id"), primary_key=True),
        sa.Column("group_name", sa.Text(), nullable=False),
    )


def downgrade():
    op.drop_table("competition_season_group_memberships")

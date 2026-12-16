"""Keep the division alongside the parent conference or league."""

from alembic import op
import sqlalchemy as sa

revision = "20261215_02"
down_revision = "20261215_01"
branch_labels = depends_on = None


def upgrade():
    op.add_column("competition_season_group_memberships", sa.Column("division_name", sa.Text()))


def downgrade():
    op.drop_column("competition_season_group_memberships", "division_name")

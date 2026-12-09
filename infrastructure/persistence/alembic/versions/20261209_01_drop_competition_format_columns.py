"""Drop the competition format columns; competition_profiles.py is the only sporting configuration.

The columns were filled from provider standings when every competition was meant to be processed.
Only profiled competitions are processed now, and nothing writes these values any more.
Downgrade recreates the columns empty: the dropped values are not restored.
"""
import sqlalchemy as sa
from alembic import op

revision = "20261209_01"
down_revision = "20261208_01"
branch_labels = depends_on = None

_COLUMNS = (
    "number_of_teams",
    "total_regular_season_games",
    "standings_grouping",
    "competition_config_source",
    "has_standings_source_endpoint",
)


def upgrade():
    for column in _COLUMNS:
        op.drop_column("competitions", column)


def downgrade():
    op.add_column("competitions", sa.Column("number_of_teams", sa.Integer()))
    op.add_column("competitions", sa.Column("total_regular_season_games", sa.Integer()))
    op.add_column("competitions", sa.Column("standings_grouping", sa.Text()))
    op.add_column("competitions", sa.Column("competition_config_source", sa.Text()))
    op.add_column(
        "competitions",
        sa.Column("has_standings_source_endpoint", sa.Boolean(), server_default=sa.true()),
    )

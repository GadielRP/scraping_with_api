"""Mark the line whose history is analysed (Historical Reference Line).

``main_line`` keeps the current main line selected from /odds. The new
``historical_reference`` flag marks the line that carries a usable opening and
history; one line can hold both roles. Existing quotes keep NULL (not
evaluated); readers fall back to ``main_line`` when a family has no reference.
The mainline cache stores reference rows separately, so its unique key now
includes the flag.
"""
from alembic import op
import sqlalchemy as sa

revision = "20261203_01"
down_revision = "20261114_01"
branch_labels = depends_on = None

CACHE = "oddspapi_mainline_outcome_cache"
CACHE_UNIQUE = "unique_oddspapi_mainline_outcome_cache"
CACHE_KEY = ["event_id", "bookmaker_slug", "source_market_id", "source_outcome_id"]


def upgrade():
    op.add_column("market_choice_quotes", sa.Column("historical_reference", sa.Boolean(), nullable=True))
    with op.batch_alter_table(CACHE) as batch_op:
        batch_op.add_column(sa.Column(
            "historical_reference", sa.Boolean(), nullable=False, server_default=sa.false(),
        ))
        batch_op.drop_constraint(CACHE_UNIQUE, type_="unique")
        batch_op.create_unique_constraint(CACHE_UNIQUE, CACHE_KEY + ["historical_reference"])


def downgrade():
    op.execute(f"DELETE FROM {CACHE} WHERE historical_reference")
    with op.batch_alter_table(CACHE) as batch_op:
        batch_op.drop_constraint(CACHE_UNIQUE, type_="unique")
        batch_op.create_unique_constraint(CACHE_UNIQUE, CACHE_KEY)
        batch_op.drop_column("historical_reference")
    op.drop_column("market_choice_quotes", "historical_reference")

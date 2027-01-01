"""Record the key moment whose /odds capture filled each mainline cache row.

Existing rows get 5: nearly all of them were captured at T-5, the only moment
configured for OddsPapi until now. New rows never rely on a default, so a writer
that omits the moment leaves NULL instead of a false 5.
"""
from alembic import op
import sqlalchemy as sa

revision = "20270101_01"
down_revision = "20261215_02"
branch_labels = depends_on = None

CACHE = "oddspapi_mainline_outcome_cache"
COLUMN = "minutes_until_start"


def upgrade():
    op.add_column(CACHE, sa.Column(COLUMN, sa.SmallInteger(), nullable=True, server_default="5"))
    with op.batch_alter_table(CACHE) as batch_op:
        batch_op.alter_column(COLUMN, server_default=None)


def downgrade():
    op.drop_column(CACHE, COLUMN)

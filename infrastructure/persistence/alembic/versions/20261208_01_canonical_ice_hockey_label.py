"""Store ice hockey under its single canonical label.

Since late September 2026 the provider labels ice hockey as ``Hockey``, and every event or season
written afterwards kept that alias. Readers that compare the canonical ``Ice hockey`` (the season
results view, among others) missed those rows: NHL overtime and shootouts counted as regulation.
Writers now persist ``modules.sports.catalog.SportLabel``; this corrects the rows already stored.
The labels are frozen here so the migration does not change with the catalogue.
Downgrade keeps the canonical label: restoring the alias would reintroduce the split.
"""
from alembic import op

revision = "20261208_01"
down_revision = "20261203_01"
branch_labels = depends_on = None

ALIASES = {"Hockey": "Ice hockey"}


def upgrade():
    for table in ("events", "seasons"):
        for alias, label in ALIASES.items():
            op.execute(f"UPDATE {table} SET sport = '{label}' WHERE sport = '{alias}'")


def downgrade():
    pass

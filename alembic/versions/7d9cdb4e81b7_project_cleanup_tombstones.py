"""project_cleanup_tombstones

Revision ID: 7d9cdb4e81b7
Revises: c3fabcf6a2e1
Create Date: 2026-11-29 02:44:57.051636

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '7d9cdb4e81b7'
down_revision: Union[str, Sequence[str], None] = 'c3fabcf6a2e1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # The initial revision uses current metadata on fresh databases.
    op.create_table(
        "project_tombstones",
        sa.Column("project_id", sa.Uuid(), primary_key=True),
        sa.Column("lifecycle_version", sa.Integer(), nullable=False),
        sa.Column("deleting_since", sa.DateTime(timezone=True), nullable=False),
        if_not_exists=True,
    )


def downgrade() -> None:
    raise NotImplementedError("Removing tombstones would discard project deletion history")

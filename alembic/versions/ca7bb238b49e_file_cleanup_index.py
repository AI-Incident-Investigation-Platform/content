"""file_cleanup_index

Revision ID: ca7bb238b49e
Revises: 7d9cdb4e81b7
Create Date: 2026-12-14 01:39:00.109258

"""
from typing import Sequence, Union

from alembic import op


revision: str = 'ca7bb238b49e'
down_revision: Union[str, Sequence[str], None] = '7d9cdb4e81b7'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # На новой базе 0001_content уже создала индекс из текущей metadata.
    op.create_index("ix_files_status_created", "files", ["status", "created_at"], if_not_exists=True)


def downgrade() -> None:
    op.drop_index("ix_files_status_created", table_name="files")

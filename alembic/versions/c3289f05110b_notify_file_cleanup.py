"""notify_file_cleanup

Revision ID: c3289f05110b
Revises: ca7bb238b49e
Create Date: 2026-12-23 21:23:38.757720

"""
from typing import Sequence, Union

from alembic import op


revision: str = 'c3289f05110b'
down_revision: Union[str, Sequence[str], None] = 'ca7bb238b49e'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION notify_file_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_notify('file_cleanup', '');
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER notify_file_cleanup
        AFTER INSERT OR UPDATE OF status, created_at ON files
        FOR EACH ROW WHEN (NEW.status IN ('pending', 'deleting_pending', 'deleting_ready'))
        EXECUTE FUNCTION notify_file_cleanup()
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER notify_file_cleanup ON files")
    op.execute("DROP FUNCTION notify_file_cleanup()")

"""Allow resumable file deletion states."""

import sqlalchemy as sa
from alembic import op

revision = "c3fabcf6a2e1"
down_revision = "0001_content"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(op.f("ck_files_status"), "files", type_="check")
    op.create_check_constraint(
        op.f("ck_files_status"),
        "files",
        "status IN ('pending','ready','deleting_pending','deleting_ready')",
    )


def downgrade() -> None:
    count = op.get_bind().execute(
        sa.text("SELECT count(*) FROM files WHERE status IN ('deleting_pending','deleting_ready')")
    ).scalar_one()
    if count:
        raise NotImplementedError("Finish pending S3 deletions before removing deletion states")
    op.drop_constraint(op.f("ck_files_status"), "files", type_="check")
    op.create_check_constraint(op.f("ck_files_status"), "files", "status IN ('pending','ready')")

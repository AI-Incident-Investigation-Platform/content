from uuid import UUID


def project_prefix(project_id: UUID) -> str:
    return f"projects/{project_id}/"


def upload_key(project_id: UUID, file_id: UUID) -> str:
    return f"{project_prefix(project_id)}{file_id}"


def export_key(project_id: UUID, file_id: UUID) -> str:
    return f"{project_prefix(project_id)}exports/{file_id}.pdf"

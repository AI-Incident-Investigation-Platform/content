import json
from uuid import UUID


def format_report_payload(payload: object, project_id: UUID) -> tuple[str, str]:
    if not isinstance(payload, dict):
        raise ValueError("invalid investigation report response")
    report = payload.get("report")
    incident = payload.get("incident")
    if not isinstance(report, dict) or not isinstance(incident, dict):
        raise ValueError("invalid investigation report response")
    if incident.get("project_id") != str(project_id):
        raise ValueError("investigation report belongs to a different project")
    incident_title = incident.get("title")
    title = (
        incident_title
        if isinstance(incident_title, str) and incident_title
        else "Investigation report"
    )
    lines = [f"Incident: {title}"]
    for key in ("severity", "status"):
        value = incident.get(key)
        if isinstance(value, str) and value:
            lines.append(f"{key.capitalize()}: {value}")
    lines.append("")
    for key, value in report.items():
        rendered = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        lines.append(f"{key}: {rendered}")
    return title, "\n".join(lines)

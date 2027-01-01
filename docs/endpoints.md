# HTTP API

Prefix: `/api/v1`. A user Bearer JWT for audience `aiip` and a live session
in Dragonfly are required. Errors: `401` no session,
`403` no permission, `404` absent object/project, `409` immutable attachment
or quota, `412` stale document version, `422` bad input, `503` dependency.

| Method | Path | Request | Response | Permission |
|---|---|---|---|---|
| GET | `/projects/{id}/documents` | `kind`, `target_type`, `target_id`, `cursor` | `DocumentsPage` | `project.read` |
| POST | `/projects/{id}/documents` | `DocumentCreate` | `201 Document` | `document.write` |
| GET | `/documents/{id}` | — | `Document`, `ETag: version` | `project.read` |
| PATCH | `/documents/{id}` | `DocumentPatch`, `If-Match: version` | `Document`; stale `412` | `document.write` |
| DELETE | `/documents/{id}` | — | `204` | `document.write` |
| GET | `/documents/{id}/versions[/{v}]` | — | versions / `DocumentVersion` | `project.read` |
| PUT/DELETE | `/documents/{id}/links/{service\|incident}/{target_id}` | — | `204` | `document.write` |
| POST | `/uploads` | `UploadCreate` | `201 Upload` | `document.write` and target write permission |
| POST | `/uploads/{id}/complete` | — | `File` | uploader with `document.write`; pending: target write permission |
| GET | `/files/{id}` | — | `FileLink` | `project.read`; incident/review attachments: `report.read`; export: requester with `report.read` |
| DELETE | `/files/{id}` | — | `204` | uploader or `document.write`; export: requester with `report.read` |
| PUT/DELETE | `/attachments/{type}/{target_id}/{file_id}` | — | `204` | document: `document.write`; incident: `incident.manage`; review: `review.write` |
| POST | `/projects/{id}/exports` | `ExportCreate`, optional `Idempotency-Key` (16–128 characters) | `202 Export`, `409` on key conflict | `report.read` |
| GET | `/exports/{id}` | — | `Export` | requester with `report.read` |

`Document` has `id`, `project_id`, `kind`, `title`, `version`, Markdown
`body`, `links`, authors and timestamps. `DocumentPatch` contains optional
`title` and `body` (at least one). Body limit is 1 MiB; title limit 300.
`UploadCreate` has `project_id`, `file_name`, `mime`, `size` (1–25 MiB),
hex `sha256`, optional `{type,id}` target. `Upload` supplies presigned PUT
URL, headers and expiry. `FileLink` supplies a five minute download URL.
`ExportCreate` is `{kind: document|investigation_report, target_id,
format: pdf}`; status is `queued|rendering|ready|failed`.
Generated PDFs cannot be attached or completed as uploads (404). Deleting
the result keeps the export `ready` with `file_id: null`.

Document links and attachments require existing targets in the same project.
Missing or foreign targets return `404`; dependency failure returns `503`.
Reading services and incidents requires `project.read`. Review lookup uses
`GET /internal/v1/projects/{project_id}/reviews/{review_id}` on incidents
with the user's Bearer token and `review.write`. Success is `204` without a body.
Document creation and link PUT validate unique service IDs in sequential
batches of up to 100 UUIDs per request to
`POST /internal/v1/projects/{project_id}/catalog/validate` on projects with
the user's Bearer token and `{"kind":"service","ids":["<uuid>"]}`.
Only `204` confirms the IDs. A `404` maps to `404 not_found`; other failures
and a concurrent change to the local guard return `503 dependency_unavailable`.

## Internal API

Before deleting a service, projects calls
`POST /internal/v1/projects/{project_id}/catalog/check-references` with
`{"kind":"service","id":"<uuid>"}`. Requires a user Bearer token and
`project.manage`. Returns `200 {"referenced":true}` if a document in this
project links to the service, otherwise `200 {"referenced":false}`.
The check advances the local guard even when no document matches.
Errors: `401` missing or invalid user Bearer, `403` insufficient permission,
`404` unknown project, `422` invalid input, `503` unavailable dependency.

The public OpenAPI source in `docs/contracts` is outside this repository;
these content schemas need to be merged there before the shared generated
schema can include them.

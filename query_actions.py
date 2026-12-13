"""Helpers for Looker query-level batch and streaming actions."""

from __future__ import annotations

import base64
import csv
import io
import json
import os
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

QUERY_BATCH_ACTION_NAME = "bigquery_query_batch_action"
QUERY_STREAM_ACTION_NAME = "bigquery_query_stream_action"
QUERY_RESULT_ACTIONS = frozenset({QUERY_BATCH_ACTION_NAME, QUERY_STREAM_ACTION_NAME})

ACTION_TYPE_OPTIONS = (
    ("flag_for_review", "Flag rows for review"),
    ("launch_campaign", "Add to campaign / audience"),
    ("approve_batch", "Approve batch"),
    ("export_snapshot", "Archive snapshot"),
)
PRIORITY_OPTIONS = (
    ("low", "Low"),
    ("medium", "Medium"),
    ("high", "High"),
    ("critical", "Critical"),
)
CHANNEL_OPTIONS = (
    ("email", "Email"),
    ("sms", "SMS"),
    ("push", "Push notification"),
    ("crm", "CRM sync"),
)
APPROVAL_OPTIONS = (
    ("approved", "Approved"),
    ("approved_with_conditions", "Approved with conditions"),
    ("rejected", "Rejected"),
)

DEFAULT_MAX_ROWS = 5000
DEFAULT_MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024
DEFAULT_DOWNLOAD_TIMEOUT_SECONDS = 60
BQ_INSERT_CHUNK_SIZE = 500
MAX_CACHED_BATCHES = 50
MAX_CACHED_ROWS_PER_BATCH = 200
MAX_NOTES_LENGTH = 4000
MAX_TEXT_FIELD_LENGTH = 256

DownloadFetcher = Callable[[str, set[str], int, int], tuple[bytes, str]]


class QueryActionError(Exception):
    """Client-visible validation or payload error."""

    def __init__(
        self,
        message: str,
        status_code: int = 400,
        validation_errors: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.validation_errors = validation_errors or {}


@dataclass
class ParsedQueryResult:
    """Normalized representation of a Looker query attachment."""

    attachment_format: str
    rows: list[dict[str, Any]]
    rendered_rows: list[dict[str, Any] | None]
    tagged_rows: list[dict[str, dict[str, Any]] | None]
    fields: list[dict[str, Any]]
    generated_sql: str | None


class RecentBatchStore:
    """Thread-safe bounded in-memory cache of recent query action batches.

    Provides instant visibility in the inspector UI while BigQuery streaming
    inserts are still inside the streaming buffer (where tabledata.list cannot
    yet see them), without requiring roles/bigquery.jobUser.
    """

    def __init__(
        self,
        max_batches: int = MAX_CACHED_BATCHES,
        max_rows_per_batch: int = MAX_CACHED_ROWS_PER_BATCH,
    ) -> None:
        self._max_batches = max_batches
        self._max_rows_per_batch = max_rows_per_batch
        self._batches: deque[dict[str, Any]] = deque(maxlen=max_batches)
        self._rows_by_batch: dict[str, list[dict[str, Any]]] = {}
        self._lock = threading.Lock()

    def record(self, batch: dict[str, Any], rows: list[dict[str, Any]]) -> None:
        batch_id = str(batch["batch_id"])
        batch_copy = dict(batch)
        rows_copy = [dict(r) for r in rows[: self._max_rows_per_batch]]
        with self._lock:
            if len(self._batches) == self._max_batches:
                evicted = self._batches[0]
                self._rows_by_batch.pop(str(evicted.get("batch_id")), None)
            self._batches.append(batch_copy)
            self._rows_by_batch[batch_id] = rows_copy

    def list_batches(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(b) for b in reversed(self._batches)]

    def get_batch(self, batch_id: str) -> tuple[dict[str, Any] | None, list[dict[str, Any]] | None]:
        with self._lock:
            for batch in self._batches:
                if batch.get("batch_id") == batch_id:
                    rows = self._rows_by_batch.get(batch_id, [])
                    return dict(batch), [dict(r) for r in rows]
            return None, None


def get_allowed_looker_hosts() -> set[str]:
    raw = os.environ.get("ALLOWED_LOOKER_HOST", "")
    hosts: set[str] = set()
    for part in raw.split(","):
        candidate = part.strip().lower()
        if not candidate:
            continue
        if "://" in candidate:
            parsed = urllib.parse.urlparse(candidate)
            if parsed.hostname:
                hosts.add(parsed.hostname.lower())
        else:
            hosts.add(candidate.split(":", 1)[0])
    return hosts


def get_max_query_rows() -> int:
    raw = os.environ.get("MAX_QUERY_ACTION_ROWS", str(DEFAULT_MAX_ROWS))
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_ROWS
    return max(1, min(value, 50000))


def _select_default(raw: Any, options: tuple[tuple[str, str], ...], fallback: str) -> str:
    valid = {name for name, _ in options}
    if isinstance(raw, str) and raw in valid:
        return raw
    return fallback


def _text_default(raw: Any) -> str:
    return raw if isinstance(raw, str) else ""


def get_query_batch_form_fields(form_params: dict[str, Any]) -> list[dict[str, Any]]:
    """Build interactive Looker Action Form fields for query-result actions."""
    action_type = _select_default(
        form_params.get("action_type"),
        ACTION_TYPE_OPTIONS,
        ACTION_TYPE_OPTIONS[0][0],
    )
    fields: list[dict[str, Any]] = [
        {
            "name": "action_type",
            "label": "Action type",
            "description": "Choose what to do with all rows returned by this query.",
            "type": "select",
            "required": True,
            "interactive": True,
            "default": action_type,
            "options": [
                {"name": name, "label": label} for name, label in ACTION_TYPE_OPTIONS
            ],
        }
    ]

    if action_type == "flag_for_review":
        fields.append(
            {
                "name": "priority",
                "label": "Priority",
                "type": "select",
                "required": True,
                "default": _select_default(
                    form_params.get("priority"), PRIORITY_OPTIONS, "medium"
                ),
                "options": [
                    {"name": name, "label": label} for name, label in PRIORITY_OPTIONS
                ],
            }
        )
        fields.append(
            {
                "name": "assignee",
                "label": "Assignee (email or team)",
                "description": "Optional owner or queue for the flagged rows.",
                "type": "text",
                "required": False,
                "default": _text_default(form_params.get("assignee")),
            }
        )
    elif action_type == "launch_campaign":
        fields.append(
            {
                "name": "campaign_name",
                "label": "Campaign name",
                "description": "Identifier for the target audience or campaign.",
                "type": "text",
                "required": True,
                "default": _text_default(form_params.get("campaign_name")),
            }
        )
        fields.append(
            {
                "name": "channel",
                "label": "Channel",
                "type": "select",
                "required": True,
                "default": _select_default(
                    form_params.get("channel"), CHANNEL_OPTIONS, "email"
                ),
                "options": [
                    {"name": name, "label": label} for name, label in CHANNEL_OPTIONS
                ],
            }
        )
    elif action_type == "approve_batch":
        fields.append(
            {
                "name": "approval_status",
                "label": "Decision",
                "type": "select",
                "required": True,
                "default": _select_default(
                    form_params.get("approval_status"), APPROVAL_OPTIONS, "approved"
                ),
                "options": [
                    {"name": name, "label": label} for name, label in APPROVAL_OPTIONS
                ],
            }
        )
    elif action_type == "export_snapshot":
        fields.append(
            {
                "name": "snapshot_label",
                "label": "Snapshot label",
                "description": "Short label describing this archived query snapshot.",
                "type": "text",
                "required": True,
                "default": _text_default(form_params.get("snapshot_label")),
            }
        )

    fields.append(
        {
            "name": "notes",
            "label": "Notes",
            "description": "Optional context saved alongside this batch.",
            "type": "textarea",
            "required": False,
            "default": _text_default(form_params.get("notes")),
        }
    )
    return fields


def validate_query_batch_form_params(raw_form_params: Any) -> dict[str, str]:
    """Validate and normalize form_params submitted for a query-result action."""
    if not isinstance(raw_form_params, dict):
        raise QueryActionError("Form values are missing.", 400)

    action_type = raw_form_params.get("action_type")
    valid_action_types = {name for name, _ in ACTION_TYPE_OPTIONS}
    if not isinstance(action_type, str) or action_type not in valid_action_types:
        raise QueryActionError(
            "Choose a valid action type.",
            400,
            validation_errors={"action_type": "Choose a valid action type."},
        )

    cleaned: dict[str, str] = {"action_type": action_type}
    errors: dict[str, str] = {}

    if action_type == "flag_for_review":
        priority = raw_form_params.get("priority", "medium")
        if not isinstance(priority, str) or priority not in {n for n, _ in PRIORITY_OPTIONS}:
            errors["priority"] = "Choose a valid priority."
        else:
            cleaned["priority"] = priority
        assignee = raw_form_params.get("assignee", "")
        if not isinstance(assignee, str):
            errors["assignee"] = "Assignee must be text."
        elif len(assignee.strip()) > MAX_TEXT_FIELD_LENGTH:
            errors["assignee"] = f"Assignee must be at most {MAX_TEXT_FIELD_LENGTH} characters."
        elif assignee.strip():
            cleaned["assignee"] = assignee.strip()
    elif action_type == "launch_campaign":
        campaign_name = raw_form_params.get("campaign_name", "")
        if not isinstance(campaign_name, str) or not campaign_name.strip():
            errors["campaign_name"] = "Campaign name is required."
        elif len(campaign_name.strip()) > MAX_TEXT_FIELD_LENGTH:
            errors["campaign_name"] = (
                f"Campaign name must be at most {MAX_TEXT_FIELD_LENGTH} characters."
            )
        else:
            cleaned["campaign_name"] = campaign_name.strip()
        channel = raw_form_params.get("channel", "email")
        if not isinstance(channel, str) or channel not in {n for n, _ in CHANNEL_OPTIONS}:
            errors["channel"] = "Choose a valid channel."
        else:
            cleaned["channel"] = channel
    elif action_type == "approve_batch":
        approval_status = raw_form_params.get("approval_status", "approved")
        if not isinstance(approval_status, str) or approval_status not in {
            n for n, _ in APPROVAL_OPTIONS
        }:
            errors["approval_status"] = "Choose a valid decision."
        else:
            cleaned["approval_status"] = approval_status
    elif action_type == "export_snapshot":
        snapshot_label = raw_form_params.get("snapshot_label", "")
        if not isinstance(snapshot_label, str) or not snapshot_label.strip():
            errors["snapshot_label"] = "Snapshot label is required."
        elif len(snapshot_label.strip()) > MAX_TEXT_FIELD_LENGTH:
            errors["snapshot_label"] = (
                f"Snapshot label must be at most {MAX_TEXT_FIELD_LENGTH} characters."
            )
        else:
            cleaned["snapshot_label"] = snapshot_label.strip()

    notes = raw_form_params.get("notes", "")
    if not isinstance(notes, str):
        errors["notes"] = "Notes must be text."
    elif len(notes) > MAX_NOTES_LENGTH:
        errors["notes"] = f"Notes must be at most {MAX_NOTES_LENGTH} characters."
    else:
        cleaned["notes"] = notes

    if errors:
        first_msg = next(iter(errors.values()))
        raise QueryActionError(first_msg, 400, validation_errors=errors)

    return cleaned


class _SameHostRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Reject redirects to non-HTTPS URLs or hosts outside the allowlist."""

    def __init__(self, allowed_hosts: set[str]) -> None:
        super().__init__()
        self._allowed_hosts = allowed_hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        validate_download_url(newurl, self._allowed_hosts)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def validate_download_url(url: str, allowed_hosts: set[str]) -> None:
    if not allowed_hosts:
        raise QueryActionError(
            "Streaming downloads are disabled: ALLOWED_LOOKER_HOST is not configured.",
            503,
        )
    if not isinstance(url, str) or not url.strip():
        raise QueryActionError("Missing download_url in scheduled_plan.", 400)
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() != "https":
        raise QueryActionError("download_url must use HTTPS.", 400)
    hostname = (parsed.hostname or "").lower()
    if hostname not in allowed_hosts:
        raise QueryActionError(
            "download_url host is not in the configured ALLOWED_LOOKER_HOST allowlist.",
            400,
        )
    if parsed.username or parsed.password:
        raise QueryActionError("download_url must not contain embedded credentials.", 400)


def fetch_download_url(
    url: str,
    allowed_hosts: set[str],
    max_bytes: int = DEFAULT_MAX_DOWNLOAD_BYTES,
    timeout_seconds: int = DEFAULT_DOWNLOAD_TIMEOUT_SECONDS,
) -> tuple[bytes, str]:
    """Fetch a one-time Looker download_url with strict host and size checks."""
    validate_download_url(url, allowed_hosts)
    opener = urllib.request.build_opener(_SameHostRedirectHandler(allowed_hosts))
    req = urllib.request.Request(
        url,
        method="GET",
        headers={"User-Agent": "looker-bigquery-action-hub/1.0"},
    )
    try:
        with opener.open(req, timeout=timeout_seconds) as resp:
            content_type = resp.headers.get("Content-Type", "")
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = resp.read(64 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise QueryActionError(
                        f"Downloaded query result exceeds the {max_bytes // (1024 * 1024)} MiB demo limit.",
                        413,
                    )
                chunks.append(chunk)
            return b"".join(chunks), content_type
    except QueryActionError:
        raise
    except urllib.error.HTTPError as exc:
        raise QueryActionError(
            f"Failed to download query results from Looker (HTTP {exc.code}).",
            502,
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise QueryActionError(
            "Failed to reach Looker download_url.",
            502,
        ) from exc


def _extract_cell_value(cell: Any) -> tuple[Any, Any | None]:
    """Return (raw_value, rendered_value_or_None) for a json_detail cell."""
    if isinstance(cell, dict):
        if "value" in cell or "rendered" in cell:
            val = cell.get("value")
            rendered = cell.get("rendered")
            return val, rendered
        # Pivoted measure cell: {pivot_key: {"value": ..., "rendered": ...}}
        raw_map: dict[str, Any] = {}
        rendered_map: dict[str, Any] = {}
        for pkey, pval in cell.items():
            rv, rr = _extract_cell_value(pval)
            raw_map[str(pkey)] = rv
            if rr is not None:
                rendered_map[str(pkey)] = rr
        return raw_map, (rendered_map or None)
    return cell, None


def _parse_json_detail(detail: dict[str, Any]) -> ParsedQueryResult:
    raw_data = detail.get("data")
    if not isinstance(raw_data, list):
        raise QueryActionError(
            "json_detail attachment is missing a 'data' array.", 400
        )

    fields_meta: list[dict[str, Any]] = []
    field_tags: dict[str, list[str]] = {}
    fields_obj = detail.get("fields")
    if isinstance(fields_obj, dict):
        for group in ("dimensions", "measures", "table_calculations", "pivots"):
            items = fields_obj.get(group)
            if not isinstance(items, list):
                continue
            for item in items:
                if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                    continue
                tags = [
                    str(t) for t in (item.get("tags") or []) if isinstance(t, str) and t
                ]
                if tags:
                    field_tags[item["name"]] = tags
                fields_meta.append(
                    {
                        "name": item["name"],
                        "label": item.get("label") or item.get("label_short") or item["name"],
                        "type": item.get("type"),
                        "category": group,
                        "tags": tags,
                    }
                )

    rows: list[dict[str, Any]] = []
    rendered_rows: list[dict[str, Any] | None] = []
    tagged_rows: list[dict[str, dict[str, Any]] | None] = []
    for entry in raw_data:
        if not isinstance(entry, dict):
            continue
        flat: dict[str, Any] = {}
        rendered: dict[str, Any] = {}
        tagged: dict[str, dict[str, Any]] = {}
        for field_name, cell in entry.items():
            val, rend = _extract_cell_value(cell)
            flat[str(field_name)] = val
            if rend is not None and rend != val:
                rendered[str(field_name)] = rend
            for tag in field_tags.get(str(field_name), ()):
                tagged.setdefault(tag, {})[str(field_name)] = val
        rows.append(flat)
        rendered_rows.append(rendered or None)
        tagged_rows.append(tagged or None)

    sql = detail.get("sql")
    generated_sql = sql if isinstance(sql, str) and sql.strip() else None
    has_detail_meta = any(k in detail for k in ("fields", "sql", "pivots", "totals_data"))
    if not has_detail_meta and raw_data:
        first = raw_data[0]
        if isinstance(first, dict):
            has_detail_meta = any(
                isinstance(v, dict) and ("value" in v or "rendered" in v)
                for v in first.values()
            )
    if not fields_meta and rows:
        seen_names: set[str] = set()
        for r in rows:
            for k in r:
                if k not in seen_names:
                    seen_names.add(k)
                    fields_meta.append(
                        {"name": k, "label": k, "type": None, "category": None, "tags": []}
                    )
    return ParsedQueryResult(
        attachment_format="json_detail" if has_detail_meta else "json",
        rows=rows,
        rendered_rows=rendered_rows,
        tagged_rows=tagged_rows,
        fields=fields_meta,
        generated_sql=generated_sql,
    )


def _parse_json_list(items: list[Any]) -> ParsedQueryResult:
    rows: list[dict[str, Any]] = []
    field_names: list[str] = []
    seen: set[str] = set()
    for entry in items:
        if not isinstance(entry, dict):
            continue
        row = {str(k): v for k, v in entry.items()}
        for k in row:
            if k not in seen:
                seen.add(k)
                field_names.append(k)
        rows.append(row)
    fields_meta = [{"name": n, "label": n, "type": None, "category": None, "tags": []} for n in field_names]
    return ParsedQueryResult(
        attachment_format="json",
        rows=rows,
        rendered_rows=[None] * len(rows),
        tagged_rows=[None] * len(rows),
        fields=fields_meta,
        generated_sql=None,
    )


def _parse_csv_text(text: str) -> ParsedQueryResult:
    cleaned = text.lstrip("\ufeff")
    reader = csv.DictReader(io.StringIO(cleaned))
    if reader.fieldnames is None:
        return ParsedQueryResult(
            attachment_format="csv",
            rows=[],
            rendered_rows=[],
            tagged_rows=[],
            fields=[],
            generated_sql=None,
        )
    field_names = [str(f) for f in reader.fieldnames if f is not None]
    rows: list[dict[str, Any]] = []
    for raw_row in reader:
        row = {str(k): v for k, v in raw_row.items() if k is not None}
        rows.append(row)
    fields_meta = [{"name": n, "label": n, "type": None, "category": None, "tags": []} for n in field_names]
    return ParsedQueryResult(
        attachment_format="csv",
        rows=rows,
        rendered_rows=[None] * len(rows),
        tagged_rows=[None] * len(rows),
        fields=fields_meta,
        generated_sql=None,
    )


def _parse_text_or_obj(
    content: Any,
    mimetype: str = "",
    extension: str = "",
) -> ParsedQueryResult:
    mt = (mimetype or "").lower()
    ext = (extension or "").lower().lstrip(".")

    if isinstance(content, dict):
        return _parse_json_detail(content)
    if isinstance(content, list):
        return _parse_json_list(content)

    if isinstance(content, bytes):
        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise QueryActionError("Query attachment is not valid UTF-8.", 400) from exc
    elif isinstance(content, str):
        if ";base64" in mt:
            try:
                decoded = base64.b64decode(content, validate=True)
                text = decoded.decode("utf-8-sig")
            except (ValueError, UnicodeDecodeError) as exc:
                raise QueryActionError(
                    "Base64-encoded query attachment could not be decoded.", 400
                ) from exc
        else:
            text = content
    else:
        raise QueryActionError("Query attachment data is missing or unsupported.", 400)

    is_csv_hint = "csv" in mt or ext == "csv"
    is_json_hint = "json" in mt or ext in {"json", "json_detail"}
    stripped = text.lstrip("\ufeff \t\r\n")

    if is_json_hint or (not is_csv_hint and stripped[:1] in {"{", "["}):
        try:
            parsed = json.loads(text.lstrip("\ufeff"))
        except json.JSONDecodeError as exc:
            raise QueryActionError("Query attachment is not valid JSON.", 400) from exc
        if isinstance(parsed, dict):
            return _parse_json_detail(parsed)
        if isinstance(parsed, list):
            return _parse_json_list(parsed)
        raise QueryActionError("Unsupported JSON query attachment structure.", 400)

    if is_csv_hint or stripped:
        return _parse_csv_text(text)

    raise QueryActionError("Query attachment is empty.", 400)


def extract_query_result(
    payload: dict[str, Any],
    *,
    require_download_url: bool,
    allowed_hosts: set[str],
    download_fetcher: DownloadFetcher | None = None,
) -> tuple[ParsedQueryResult, str]:
    """Extract and parse query rows from a push attachment or download_url.

    Returns (ParsedQueryResult, delivery_mode) where delivery_mode is "push" or "url".
    """
    attachment = payload.get("attachment")
    scheduled_plan = payload.get("scheduled_plan")
    mimetype = ""
    extension = ""
    if isinstance(attachment, dict):
        mimetype = str(attachment.get("mimetype") or "")
        extension = str(attachment.get("extension") or "")

    download_url = None
    if isinstance(scheduled_plan, dict):
        raw_url = scheduled_plan.get("download_url")
        if isinstance(raw_url, str) and raw_url.strip():
            download_url = raw_url.strip()

    if require_download_url:
        if not download_url:
            raise QueryActionError(
                "This streaming action requires scheduled_plan.download_url "
                "(supported_download_settings=['url']).",
                400,
            )
        fetcher = download_fetcher or fetch_download_url
        raw_bytes, resp_content_type = fetcher(
            download_url,
            allowed_hosts,
            DEFAULT_MAX_DOWNLOAD_BYTES,
            DEFAULT_DOWNLOAD_TIMEOUT_SECONDS,
        )
        effective_mt = mimetype or resp_content_type
        return _parse_text_or_obj(raw_bytes, effective_mt, extension), "url"

    if isinstance(attachment, dict) and attachment.get("data") is not None:
        return _parse_text_or_obj(attachment["data"], mimetype, extension), "push"

    if download_url:
        fetcher = download_fetcher or fetch_download_url
        raw_bytes, resp_content_type = fetcher(
            download_url,
            allowed_hosts,
            DEFAULT_MAX_DOWNLOAD_BYTES,
            DEFAULT_DOWNLOAD_TIMEOUT_SECONDS,
        )
        effective_mt = mimetype or resp_content_type
        return _parse_text_or_obj(raw_bytes, effective_mt, extension), "url"

    raise QueryActionError(
        "The query payload is missing attachment.data. "
        "Ensure Looker sends json_detail, json, or csv format.",
        400,
    )


def _opt_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    return None


def build_batch_and_row_records(
    *,
    action_name: str,
    delivery_mode: str,
    parsed: ParsedQueryResult,
    form_params: dict[str, str],
    payload: dict[str, Any],
    actor_email: str | None,
    actor_id: str | None,
    looker_instance: str | None,
    max_rows: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Build BigQuery row dicts for query_action_batches and query_action_rows."""
    batch_id = str(uuid.uuid4())
    executed_at = datetime.now(timezone.utc).isoformat()
    scheduled_plan = payload.get("scheduled_plan")
    if not isinstance(scheduled_plan, dict):
        scheduled_plan = {}
    query_obj = scheduled_plan.get("query")
    if not isinstance(query_obj, dict):
        query_obj = {}

    total_rows = len(parsed.rows)
    kept_count = min(total_rows, max_rows)
    rows_truncated = total_rows > max_rows

    filters = query_obj.get("filters")
    filters_json = (
        json.dumps(filters, ensure_ascii=False, separators=(",", ":"))
        if isinstance(filters, dict) and filters
        else None
    )
    fields_payload = parsed.fields or [
        {"name": str(f)} for f in (query_obj.get("fields") or []) if isinstance(f, str)
    ]
    fields_json = (
        json.dumps(fields_payload, ensure_ascii=False, separators=(",", ":"))
        if fields_payload
        else None
    )

    batch_record: dict[str, Any] = {
        "batch_id": batch_id,
        "executed_at": executed_at,
        "action_name": action_name,
        "delivery_mode": delivery_mode,
        "action_type": form_params["action_type"],
        "form_params_json": json.dumps(form_params, ensure_ascii=False, separators=(",", ":")),
        "actor_email": actor_email,
        "actor_id": actor_id,
        "looker_instance": looker_instance,
        "scheduled_plan_id": _opt_str(scheduled_plan.get("scheduled_plan_id")),
        "scheduled_plan_title": _opt_str(scheduled_plan.get("title")),
        "content_type": _opt_str(scheduled_plan.get("type")),
        "content_url": _opt_str(scheduled_plan.get("url")),
        "query_id": _opt_str(scheduled_plan.get("query_id") or query_obj.get("id")),
        "model": _opt_str(query_obj.get("model")),
        "explore": _opt_str(query_obj.get("view")),
        "filters_json": filters_json,
        "fields_json": fields_json,
        "generated_sql": parsed.generated_sql,
        "attachment_format": parsed.attachment_format,
        "row_count": total_rows,
        "rows_inserted": kept_count,
        "rows_truncated": rows_truncated,
        "status": "success",
    }

    row_records: list[dict[str, Any]] = []
    for idx in range(kept_count):
        rendered = parsed.rendered_rows[idx] if idx < len(parsed.rendered_rows) else None
        tagged = parsed.tagged_rows[idx] if idx < len(parsed.tagged_rows) else None
        row_records.append(
            {
                "batch_id": batch_id,
                "row_index": idx,
                "executed_at": executed_at,
                "action_name": action_name,
                "action_type": form_params["action_type"],
                "actor_email": actor_email,
                "row_data_json": json.dumps(
                    parsed.rows[idx], ensure_ascii=False, separators=(",", ":"), default=str
                ),
                "row_rendered_json": (
                    json.dumps(rendered, ensure_ascii=False, separators=(",", ":"), default=str)
                    if rendered
                    else None
                ),
                "tagged_fields_json": (
                    json.dumps(tagged, ensure_ascii=False, separators=(",", ":"), default=str)
                    if tagged
                    else None
                ),
            }
        )

    return batch_record, row_records


def serialize_bq_row(row: Any) -> dict[str, Any]:
    """Convert a google.cloud.bigquery.Row (or dict) to JSON-safe primitives."""
    items = dict(row.items()) if hasattr(row, "items") else dict(row)
    out: dict[str, Any] = {}
    for key, val in items.items():
        if isinstance(val, datetime):
            if val.tzinfo is None:
                val = val.replace(tzinfo=timezone.utc)
            out[key] = val.isoformat()
        else:
            out[key] = val
    return out

import hmac
import json
import logging
import os
import re
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable

from flask import Flask, jsonify, redirect, render_template, request
from google.api_core.exceptions import GoogleAPICallError
from google.auth.exceptions import GoogleAuthError
from google.cloud import bigquery
from werkzeug.exceptions import RequestEntityTooLarge

from query_actions import (
    BQ_INSERT_CHUNK_SIZE,
    MAX_CACHED_ROWS_PER_BATCH,
    QUERY_BATCH_ACTION_NAME,
    QUERY_RESULT_ACTIONS,
    QUERY_STREAM_ACTION_NAME,
    DownloadFetcher,
    QueryActionError,
    RecentBatchStore,
    build_batch_and_row_records,
    extract_query_result,
    get_allowed_looker_hosts,
    get_max_query_rows,
    get_query_batch_form_fields,
    serialize_bq_row,
    validate_query_batch_form_params,
)


ACTION_NAME = "bigquery_cell_capture"
QUERY_ACTION_NAME = "bigquery_query_sql_capture"
ALL_ACTION_NAMES = (
    ACTION_NAME,
    QUERY_ACTION_NAME,
    QUERY_BATCH_ACTION_NAME,
    QUERY_STREAM_ACTION_NAME,
)
CATEGORY_OPTIONS = (
    ("review", "Review"),
    ("follow_up", "Follow up"),
    ("ignore", "Ignore"),
)
_SENSITIVE_LOG_KEY_PATTERN = re.compile(
    r"authorization|cookie|token|secret|password|credential|state|csrf|"
    r"private[_-]?key|api[_-]?key|client[_-]?assertion|jwt|signature|"
    r"download[_-]?url|state[_-]?url|async[_-]?callback[_-]?url",
    re.IGNORECASE,
)
_REDACTED_LOG_VALUE = "[REDACTED]"
_MAX_LOG_PAYLOAD_BYTES = 180 * 1024
_MAX_REQUEST_BODY_BYTES = 16 * 1024 * 1024
_PUBLIC_READ_ENDPOINTS = frozenset({"index", "health", "docs", "openapi_spec", "static"})
_ALLOWED_HTTP_METHODS = frozenset({"GET", "HEAD", "POST"})
_PROJECT_ID_PATTERN = re.compile(r"^[A-Za-z0-9.:-]{1,128}$")
_BQ_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_]{1,1024}$")
_DEFAULT_RATE_LIMIT_PER_MINUTE = 120
_RATE_LIMIT_WINDOW_SECONDS = 60.0
_MAX_BQ_LIST_BATCHES = 200
_MAX_BQ_LIST_ROWS_SCAN = 5000

BigQueryClientFactory = Callable[[str], Any]


class _SlidingWindowRateLimiter:
    """Thread-safe per-IP sliding-window rate limiter.

    TODO(security): For multi-instance horizontal scaling on Cloud Run, also
    enforce distributed rate limiting via Cloud Armor or a shared store.
    """

    def __init__(self, max_requests: int, window_seconds: float) -> None:
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._buckets: dict[str, deque[float]] = {}
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        if self._max_requests <= 0:
            return True
        now = time.monotonic()
        cutoff = now - self._window_seconds
        with self._lock:
            timestamps = self._buckets.get(key)
            if timestamps is None:
                timestamps = deque()
                self._buckets[key] = timestamps
            while timestamps and timestamps[0] <= cutoff:
                timestamps.popleft()
            if len(timestamps) >= self._max_requests:
                return False
            timestamps.append(now)
            return True


def _redact_log_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            str(key): (
                _REDACTED_LOG_VALUE
                if _SENSITIVE_LOG_KEY_PATTERN.search(str(key))
                else _redact_log_value(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_log_value(item) for item in value]
    if isinstance(value, str):
        try:
            nested_value = json.loads(value)
        except json.JSONDecodeError:
            return value
        if isinstance(nested_value, (dict, list)):
            return json.dumps(
                _redact_log_value(nested_value),
                ensure_ascii=False,
                separators=(",", ":"),
            )
    return value


def _log_looker_request(
    app: Flask,
    action_name: str,
    endpoint: str,
    payload: Any,
) -> None:
    safe_payload = _redact_log_value(payload)
    serialized_payload = json.dumps(
        safe_payload, ensure_ascii=False, separators=(",", ":")
    )
    payload_bytes = serialized_payload.encode("utf-8")
    if len(payload_bytes) > _MAX_LOG_PAYLOAD_BYTES:
        preview = payload_bytes[:_MAX_LOG_PAYLOAD_BYTES].decode(
            "utf-8", errors="ignore"
        )
        safe_payload = {
            "truncated": True,
            "original_bytes": len(payload_bytes),
            "preview": preview,
        }

    log_entry = {
        "event": "looker_action_request",
        "action_name": action_name,
        "endpoint": endpoint,
        "method": request.method,
        "content_type": request.content_type,
        "content_length": request.content_length,
        "looker_instance": request.headers.get("X-Looker-Instance"),
        "payload": safe_payload,
    }
    app.logger.info(
        "LOOKER_ACTION_REQUEST %s",
        json.dumps(log_entry, ensure_ascii=False, separators=(",", ":")),
    )


def _validate_bq_destination(
    settings: dict[str, Any], keys: tuple[str, ...]
) -> tuple[dict[str, str] | None, str | None]:
    destination: dict[str, str] = {}
    for key in keys:
        value = settings.get(key)
        if not isinstance(value, str) or not value.strip():
            return None, f"Missing required action setting: {key}."
        trimmed = value.strip()
        pattern = _PROJECT_ID_PATTERN if key == "project_id" else _BQ_IDENTIFIER_PATTERN
        if not pattern.fullmatch(trimmed):
            return None, f"Invalid BigQuery identifier for {key}."
        destination[key] = trimmed
    return destination, None


def _get_default_inspector_tables() -> dict[str, str] | None:
    project_id = os.environ.get("DEFAULT_BQ_PROJECT", "").strip()
    dataset_id = os.environ.get("DEFAULT_BQ_DATASET", "").strip()
    batches_table = os.environ.get("DEFAULT_BQ_BATCHES_TABLE", "").strip()
    rows_table = os.environ.get("DEFAULT_BQ_ROWS_TABLE", "").strip()
    if not (project_id and dataset_id and batches_table and rows_table):
        return None
    if not _PROJECT_ID_PATTERN.fullmatch(project_id):
        return None
    if not all(
        _BQ_IDENTIFIER_PATTERN.fullmatch(v)
        for v in (dataset_id, batches_table, rows_table)
    ):
        return None
    return {
        "project_id": project_id,
        "batches_table": f"{project_id}.{dataset_id}.{batches_table}",
        "rows_table": f"{project_id}.{dataset_id}.{rows_table}",
    }


def _parse_optional_scalar(raw: Any, label: str, max_len: int = 320) -> tuple[str | None, str | None]:
    if raw is None:
        return None, None
    if isinstance(raw, str):
        trimmed = raw.strip()
        if len(trimmed) > max_len:
            return None, f"{label} exceeds maximum length."
        return (trimmed or None), None
    if isinstance(raw, int) and not isinstance(raw, bool):
        return str(raw), None
    return None, f"{label} must be text."


def _parse_request_json() -> Any:
    payload = request.get_json(silent=True)
    if payload is not None:
        return payload
    raw = request.get_data(cache=False, as_text=True)
    if not raw or not raw.strip():
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


def create_app(
    bigquery_client_factory: BigQueryClientFactory | None = None,
    rate_limit_per_minute: int | None = None,
    download_fetcher: DownloadFetcher | None = None,
) -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = _MAX_REQUEST_BODY_BYTES
    client_factory = bigquery_client_factory or (
        lambda project_id: bigquery.Client(project=project_id)
    )
    recent_batches = RecentBatchStore()

    configured_limit = rate_limit_per_minute
    if configured_limit is None:
        try:
            configured_limit = int(
                os.environ.get(
                    "RATE_LIMIT_PER_MINUTE", str(_DEFAULT_RATE_LIMIT_PER_MINUTE)
                )
            )
        except ValueError:
            configured_limit = _DEFAULT_RATE_LIMIT_PER_MINUTE
    rate_limiter = _SlidingWindowRateLimiter(
        max_requests=configured_limit,
        window_seconds=_RATE_LIMIT_WINDOW_SECONDS,
    )

    @app.errorhandler(RequestEntityTooLarge)
    def handle_too_large(_exc):
        return looker_response(False, "Request payload exceeds 16 MiB limit.", 413)

    @app.after_request
    def apply_security_headers(response):
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Permissions-Policy"] = (
            "camera=(), microphone=(), geolocation=()"
        )
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; "
            "script-src 'self'; "
            "style-src 'self'; "
            "connect-src 'self'; "
            "object-src 'none'; "
            "frame-ancestors 'none'; "
            "base-uri 'self'; "
            "form-action 'self'"
        )
        return response

    @app.before_request
    def enforce_method_rate_and_auth():
        if request.method not in _ALLOWED_HTTP_METHODS:
            return jsonify({"error": "Method not allowed."}), 405

        client_ip = (
            request.access_route[-1]
            if request.access_route
            else (request.remote_addr or "unknown")
        )
        if not rate_limiter.allow(client_ip):
            return jsonify({"error": "Rate limit exceeded."}), 429

        if (
            request.endpoint in _PUBLIC_READ_ENDPOINTS
            and request.method in {"GET", "HEAD"}
        ):
            return None

        token = os.environ.get("ACTION_HUB_TOKEN")
        if not token:
            app.logger.error("ACTION_HUB_TOKEN is not configured.")
            return jsonify({"error": "Action Hub authentication is not configured."}), 503

        expected = f'Token token="{token}"'
        provided = request.headers.get("Authorization", "")
        if not hmac.compare_digest(provided, expected):
            return jsonify({"error": "Unauthorized."}), 401
        return None

    @app.get("/")
    def index():
        return redirect("/docs", code=302)

    @app.get("/health")
    def health():
        return jsonify({"status": "ok"})

    @app.get("/docs", strict_slashes=False)
    def docs():
        return render_template("docs.html")

    @app.get("/openapi.json")
    def openapi_spec():
        return jsonify(build_openapi_spec())

    @app.get("/api/batches")
    def list_batches():
        raw_limit = request.args.get("limit", "25")
        try:
            limit = max(1, min(int(raw_limit), 100))
        except ValueError:
            return jsonify({"error": "limit must be an integer."}), 400

        merged: dict[str, dict[str, Any]] = {}
        for batch in recent_batches.list_batches():
            entry = dict(batch)
            entry["source"] = "memory"
            merged[str(entry["batch_id"])] = entry

        bq_warning: str | None = None
        tables = _get_default_inspector_tables()
        if tables is not None:
            try:
                client = client_factory(tables["project_id"])
                for row in client.list_rows(
                    tables["batches_table"], max_results=_MAX_BQ_LIST_BATCHES
                ):
                    entry = serialize_bq_row(row)
                    bid = str(entry.get("batch_id") or "")
                    if not bid:
                        continue
                    entry["source"] = "bigquery"
                    merged[bid] = entry
            except (GoogleAPICallError, GoogleAuthError):
                app.logger.exception("Failed to list query action batches from BigQuery.")
                bq_warning = (
                    "Could not read persisted batches from BigQuery; "
                    "showing in-memory entries only."
                )

        ordered = sorted(
            merged.values(),
            key=lambda b: str(b.get("executed_at") or ""),
            reverse=True,
        )
        return jsonify(
            {
                "batches": ordered[:limit],
                "total": len(ordered),
                "bq_configured": tables is not None,
                "bq_warning": bq_warning,
            }
        )

    @app.get("/api/batches/<batch_id>")
    def get_batch_detail(batch_id: str):
        try:
            normalized_id = str(uuid.UUID(batch_id))
        except ValueError:
            return jsonify({"error": "batch_id must be a valid UUID."}), 400

        cached_batch, cached_rows = recent_batches.get_batch(normalized_id)
        if cached_batch is not None and cached_rows is not None:
            return jsonify(
                {
                    "batch": {**cached_batch, "source": "memory"},
                    "rows": cached_rows,
                    "rows_preview_limit": MAX_CACHED_ROWS_PER_BATCH,
                    "source": "memory",
                }
            )

        tables = _get_default_inspector_tables()
        if tables is None:
            return jsonify({"error": "Batch not found."}), 404

        try:
            client = client_factory(tables["project_id"])
            found_batch: dict[str, Any] | None = None
            for row in client.list_rows(
                tables["batches_table"], max_results=_MAX_BQ_LIST_BATCHES
            ):
                entry = serialize_bq_row(row)
                if str(entry.get("batch_id")) == normalized_id:
                    found_batch = {**entry, "source": "bigquery"}
                    break
            if found_batch is None:
                return jsonify({"error": "Batch not found."}), 404

            matched_rows: list[dict[str, Any]] = []
            for row in client.list_rows(
                tables["rows_table"], max_results=_MAX_BQ_LIST_ROWS_SCAN
            ):
                entry = serialize_bq_row(row)
                if str(entry.get("batch_id")) == normalized_id:
                    matched_rows.append(entry)
            matched_rows.sort(key=lambda r: int(r.get("row_index") or 0))
            return jsonify(
                {
                    "batch": found_batch,
                    "rows": matched_rows[:MAX_CACHED_ROWS_PER_BATCH],
                    "rows_preview_limit": MAX_CACHED_ROWS_PER_BATCH,
                    "source": "bigquery",
                }
            )
        except (GoogleAPICallError, GoogleAuthError):
            app.logger.exception("Failed to fetch batch %s from BigQuery.", normalized_id)
            return jsonify({"error": "Failed to read batch from BigQuery."}), 502

    @app.post("/")
    def list_actions():
        base_url = os.environ.get("ACTION_HUB_BASE_URL", "").rstrip("/")
        if not base_url:
            app.logger.error("ACTION_HUB_BASE_URL is not configured.")
            return jsonify({"error": "Action Hub URL is not configured."}), 503

        legacy_params = [
            {
                "name": "project_id",
                "label": "BigQuery project ID",
                "description": "Google Cloud project containing the destination table.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "dataset_id",
                "label": "BigQuery dataset ID",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "table_id",
                "label": "BigQuery table ID",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "looker_user_id",
                "label": "Looker user ID",
                "description": "Mapped to Looker's built-in id user attribute.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": "id",
            },
        ]
        shared_action_settings = {
            "form_url": f"{base_url}/actions/{ACTION_NAME}/form",
            "params": legacy_params,
            "supported_download_settings": ["push"],
            "uses_oauth": False,
        }

        query_result_params = [
            {
                "name": "project_id",
                "label": "BigQuery project ID",
                "description": "Google Cloud project containing the destination tables.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "dataset_id",
                "label": "BigQuery dataset ID",
                "description": "Dataset containing the batches and rows tables.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "batches_table_id",
                "label": "Batches table ID",
                "description": "Table storing one summary row per query action execution.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "rows_table_id",
                "label": "Rows table ID",
                "description": "Table storing one row per returned query result row.",
                "required": True,
                "sensitive": False,
                "user_attribute_name": None,
            },
            {
                "name": "actor_email",
                "label": "Actor email",
                "description": "Mapped to Looker's built-in email user attribute.",
                "required": False,
                "sensitive": False,
                "user_attribute_name": "email",
            },
            {
                "name": "actor_id",
                "label": "Actor Looker ID",
                "description": "Mapped to Looker's built-in id user attribute.",
                "required": False,
                "sensitive": False,
                "user_attribute_name": "id",
            },
        ]

        return jsonify(
            {
                "label": os.environ.get("ACTION_HUB_LABEL", "BigQuery Cell Actions"),
                "integrations": [
                    {
                        **shared_action_settings,
                        "name": ACTION_NAME,
                        "label": "Save cell to BigQuery",
                        "description": (
                            "Save the selected Looker cell value and form details "
                            "to a BigQuery table."
                        ),
                        "supported_action_types": ["cell"],
                        "required_fields": [{"tag": "bigquery_write"}],
                        "url": f"{base_url}/actions/{ACTION_NAME}/execute",
                    },
                    {
                        **shared_action_settings,
                        "name": QUERY_ACTION_NAME,
                        "label": "Save Explore SQL to BigQuery",
                        "description": (
                            "Save the SQL generated for a Looker Explore query "
                            "to BigQuery."
                        ),
                        "supported_action_types": ["query"],
                        "supported_formats": ["json_detail"],
                        "required_fields": [],
                        "url": f"{base_url}/actions/{QUERY_ACTION_NAME}/execute",
                        "form_url": f"{base_url}/actions/{QUERY_ACTION_NAME}/form",
                    },
                    {
                        "name": QUERY_BATCH_ACTION_NAME,
                        "label": "Send Query Results to BigQuery",
                        "description": (
                            "Send Looker query result rows and interactive form "
                            "inputs to BigQuery (push delivery)."
                        ),
                        "supported_action_types": ["query"],
                        "supported_formats": ["json_detail", "json", "csv"],
                        "supported_formattings": ["formatted", "unformatted"],
                        "supported_visualization_formattings": ["apply", "noapply"],
                        "supported_download_settings": ["push"],
                        "required_fields": [],
                        "uses_oauth": False,
                        "params": query_result_params,
                        "url": f"{base_url}/actions/{QUERY_BATCH_ACTION_NAME}/execute",
                        "form_url": f"{base_url}/actions/{QUERY_BATCH_ACTION_NAME}/form",
                    },
                    {
                        "name": QUERY_STREAM_ACTION_NAME,
                        "label": "Send All Results to BigQuery (Streaming)",
                        "description": (
                            "Fetch Looker query results via a one-time download URL "
                            "(supports All Results) and write rows to BigQuery."
                        ),
                        "supported_action_types": ["query"],
                        "supported_formats": ["csv", "json", "json_detail"],
                        "supported_formattings": ["formatted", "unformatted"],
                        "supported_visualization_formattings": ["apply", "noapply"],
                        "supported_download_settings": ["url"],
                        "required_fields": [],
                        "uses_oauth": False,
                        "params": query_result_params,
                        "url": f"{base_url}/actions/{QUERY_STREAM_ACTION_NAME}/execute",
                        "form_url": f"{base_url}/actions/{QUERY_STREAM_ACTION_NAME}/form",
                    },
                ],
            }
        )

    @app.post("/actions/<action_name>/form")
    def action_form(action_name: str):
        if action_name not in ALL_ACTION_NAMES:
            return jsonify({"error": "Unknown action."}), 404
        payload = _parse_request_json()
        _log_looker_request(app, action_name, "form", payload)
        if not isinstance(payload, dict):
            payload = {}
        form_params = payload.get("form_params", {})
        if not isinstance(form_params, dict):
            form_params = {}
        if action_name in QUERY_RESULT_ACTIONS:
            return jsonify({"fields": get_query_batch_form_fields(form_params)})
        return jsonify({"fields": get_form_fields(form_params)})

    def _execute_query_result_action(action_name: str, payload: dict[str, Any]):
        if payload.get("type") != "query":
            return looker_response(
                False, "This action only supports query payloads.", 400
            )

        try:
            cleaned_form = validate_query_batch_form_params(payload.get("form_params"))
        except QueryActionError as exc:
            return looker_response(
                False, exc.message, exc.status_code, exc.validation_errors
            )

        settings = payload.get("data")
        if not isinstance(settings, dict):
            return looker_response(False, "Action settings are missing.", 400)

        destination, dest_err = _validate_bq_destination(
            settings, ("project_id", "dataset_id", "batches_table_id", "rows_table_id")
        )
        if dest_err or destination is None:
            return looker_response(False, dest_err or "Invalid destination.", 400)

        actor_email, email_err = _parse_optional_scalar(
            settings.get("actor_email"), "Actor email"
        )
        if email_err:
            return looker_response(False, email_err, 400)
        actor_id, id_err = _parse_optional_scalar(
            settings.get("actor_id"), "Actor Looker ID"
        )
        if id_err:
            return looker_response(False, id_err, 400)

        try:
            parsed, delivery_mode = extract_query_result(
                payload,
                require_download_url=(action_name == QUERY_STREAM_ACTION_NAME),
                allowed_hosts=get_allowed_looker_hosts(),
                download_fetcher=download_fetcher,
            )
        except QueryActionError as exc:
            return looker_response(
                False, exc.message, exc.status_code, exc.validation_errors
            )

        batch_record, row_records = build_batch_and_row_records(
            action_name=action_name,
            delivery_mode=delivery_mode,
            parsed=parsed,
            form_params=cleaned_form,
            payload=payload,
            actor_email=actor_email,
            actor_id=actor_id,
            looker_instance=request.headers.get("X-Looker-Instance"),
            max_rows=get_max_query_rows(),
        )

        batches_table = (
            f"{destination['project_id']}."
            f"{destination['dataset_id']}."
            f"{destination['batches_table_id']}"
        )
        rows_table = (
            f"{destination['project_id']}."
            f"{destination['dataset_id']}."
            f"{destination['rows_table_id']}"
        )

        try:
            client = client_factory(destination["project_id"])
            inserted_so_far = 0
            for start in range(0, len(row_records), BQ_INSERT_CHUNK_SIZE):
                chunk = row_records[start : start + BQ_INSERT_CHUNK_SIZE]
                row_errors = client.insert_rows_json(rows_table, chunk)
                if row_errors:
                    app.logger.error("BigQuery rejected query rows: %s", row_errors)
                    if inserted_so_far > 0:
                        batch_record["status"] = "partial"
                        batch_record["rows_inserted"] = inserted_so_far
                        try:
                            client.insert_rows_json(batches_table, [batch_record])
                        except (GoogleAPICallError, GoogleAuthError):
                            app.logger.exception("Failed to write partial batch record.")
                    return looker_response(
                        False,
                        "BigQuery rejected one or more query result rows. "
                        "Check the destination table schema and permissions.",
                        502,
                    )
                inserted_so_far += len(chunk)

            batch_errors = client.insert_rows_json(batches_table, [batch_record])
            if batch_errors:
                app.logger.error("BigQuery rejected batch summary row: %s", batch_errors)
                return looker_response(
                    False,
                    "BigQuery rejected the batch summary row. "
                    "Check the destination table schema and permissions.",
                    502,
                )
        except (GoogleAPICallError, GoogleAuthError):
            app.logger.exception("BigQuery write failed for query action.")
            return looker_response(
                False,
                "BigQuery write failed. Check the service credentials, permissions, "
                "and destination table schemas.",
                502,
            )

        recent_batches.record(batch_record, row_records)
        short_id = batch_record["batch_id"][:8]
        if batch_record["rows_truncated"]:
            msg = (
                f"Saved batch {short_id}: {batch_record['rows_inserted']} of "
                f"{batch_record['row_count']} rows (truncated to demo cap) "
                f"via {delivery_mode} ({parsed.attachment_format})."
            )
        else:
            msg = (
                f"Saved batch {short_id}: {batch_record['rows_inserted']} row(s) "
                f"to BigQuery via {delivery_mode} ({parsed.attachment_format})."
            )
        return looker_response(True, msg, 200)

    @app.post("/actions/<action_name>/execute")
    def execute_action(action_name: str):
        if action_name not in ALL_ACTION_NAMES:
            return jsonify({"error": "Unknown action."}), 404

        payload = _parse_request_json()
        _log_looker_request(app, action_name, "execute", payload)
        if not isinstance(payload, dict):
            return looker_response(False, "Request body must be a JSON object.", 400)

        if action_name in QUERY_RESULT_ACTIONS:
            return _execute_query_result_action(action_name, payload)

        field_value = None
        generated_sql = None
        if action_name == ACTION_NAME:
            if payload.get("type") != "cell":
                return looker_response(
                    False,
                    "This action only supports cell payloads.",
                    400,
                )
            data = payload.get("data")
            if not isinstance(data, dict):
                return looker_response(False, "The cell data is missing.", 400)
            if "value" not in data or not isinstance(data["value"], str):
                return looker_response(False, "The cell value is missing or invalid.", 400)
            field_value = data["value"]
        else:
            if payload.get("type") != "query":
                return looker_response(
                    False,
                    "This action only supports query payloads.",
                    400,
                )
            generated_sql = extract_generated_sql(payload)
            if generated_sql is None:
                return looker_response(
                    False,
                    "The query attachment does not contain generated SQL. "
                    "Ensure Looker sends json_detail format.",
                    400,
                )

        form_params = payload.get("form_params")
        if not isinstance(form_params, dict):
            return looker_response(False, "Form values are missing.", 400)

        category = form_params.get("category")
        valid_categories = {name for name, _ in CATEGORY_OPTIONS}
        if not isinstance(category, str) or category not in valid_categories:
            return looker_response(
                False,
                "Choose a valid category.",
                400,
                validation_errors={"category": "Choose a valid category."},
            )

        notes = form_params.get("notes", "")
        if not isinstance(notes, str):
            return looker_response(
                False,
                "Notes must be text.",
                400,
                validation_errors={"notes": "Notes must be text."},
            )

        settings = payload.get("data")
        if not isinstance(settings, dict):
            return looker_response(False, "Action settings are missing.", 400)
        destination, dest_err = _validate_bq_destination(
            settings, ("project_id", "dataset_id", "table_id")
        )
        if dest_err or destination is None:
            return looker_response(False, dest_err or "Invalid destination.", 400)

        looker_user_id, user_err = _parse_optional_scalar(
            settings.get("looker_user_id"), "Looker user ID"
        )
        if user_err:
            return looker_response(False, user_err, 400)

        row = build_row(
            field_value=field_value,
            category=category,
            notes=notes,
            looker_instance=request.headers.get("X-Looker-Instance"),
            generated_sql=generated_sql,
            looker_user_id=looker_user_id,
        )
        table_id = (
            f"{destination['project_id']}."
            f"{destination['dataset_id']}."
            f"{destination['table_id']}"
        )

        try:
            client = client_factory(destination["project_id"])
            errors = client.insert_rows_json(table_id, [row])
        except (GoogleAPICallError, GoogleAuthError):
            app.logger.exception("BigQuery insert failed.")
            return looker_response(
                False,
                "BigQuery write failed. Check the service credentials, permissions, "
                "and destination table schema.",
                502,
            )

        if errors:
            app.logger.error("BigQuery rejected the row: %s", errors)
            return looker_response(
                False,
                "BigQuery rejected the row. Check the destination table schema "
                "and service permissions.",
                502,
            )

        message = (
            "Cell saved to BigQuery."
            if action_name == ACTION_NAME
            else "Explore SQL saved to BigQuery."
        )
        return looker_response(True, message, 200)

    return app


def get_form_fields(form_params: dict[str, Any]) -> list[dict[str, Any]]:
    category_default = form_params.get("category", CATEGORY_OPTIONS[0][0])
    valid_categories = {name for name, _ in CATEGORY_OPTIONS}
    if not isinstance(category_default, str) or category_default not in valid_categories:
        category_default = CATEGORY_OPTIONS[0][0]
    notes_default = form_params.get("notes", "")
    if not isinstance(notes_default, str):
        notes_default = ""

    return [
        {
            "name": "category",
            "label": "Category",
            "type": "select",
            "required": True,
            "default": category_default,
            "options": [
                {"name": name, "label": label}
                for name, label in CATEGORY_OPTIONS
            ],
        },
        {
            "name": "notes",
            "label": "Notes",
            "type": "textarea",
            "required": False,
            "default": notes_default,
        },
    ]


def extract_generated_sql(payload: dict[str, Any]) -> str | None:
    attachment = payload.get("attachment")
    if not isinstance(attachment, dict):
        return None

    content = attachment.get("data")
    if isinstance(content, str):
        try:
            detail = json.loads(content)
        except json.JSONDecodeError:
            return None
    elif isinstance(content, dict):
        detail = content
    else:
        return None

    if not isinstance(detail, dict):
        return None
    sql = detail.get("sql")
    return sql if isinstance(sql, str) and sql.strip() else None


def build_row(
    field_value: str | None,
    category: str,
    notes: str,
    looker_instance: str | None,
    generated_sql: str | None = None,
    looker_user_id: str | None = None,
) -> dict[str, str | None]:
    return {
        "inserted_at": datetime.now(timezone.utc).isoformat(),
        "field_value": field_value,
        "category": category,
        "notes": notes,
        "looker_instance": looker_instance,
        "generated_sql": generated_sql,
        "looker_user_id": looker_user_id,
    }


def looker_response(
    success: bool,
    message: str,
    status_code: int,
    validation_errors: dict[str, str] | None = None,
):
    return (
        jsonify(
            {
                "looker": {
                    "success": success,
                    "message": message,
                    "refresh_query": False,
                    "validation_errors": validation_errors or {},
                    "state": None,
                }
            }
        ),
        status_code,
    )


def build_openapi_spec() -> dict[str, Any]:
    """Return an OpenAPI 3.0.3 specification for the Action Hub endpoints."""
    token_security = [{"lookerTokenAuth": []}]
    return {
        "openapi": "3.0.3",
        "info": {
            "title": "Looker BigQuery Action Hub",
            "version": "1.1.0",
            "description": (
                "Looker Action Hub API for saving cell values, Explore SQL, and "
                "full query result batches (push and streaming URL) to BigQuery."
            ),
        },
        "components": {
            "securitySchemes": {
                "lookerTokenAuth": {
                    "type": "apiKey",
                    "in": "header",
                    "name": "Authorization",
                    "description": 'Looker token header: Token token="<ACTION_HUB_TOKEN>"',
                }
            }
        },
        "paths": {
            "/health": {
                "get": {
                    "summary": "Unauthenticated health check returning service status.",
                    "responses": {"200": {"description": "Service is healthy."}},
                }
            },
            "/openapi.json": {
                "get": {
                    "summary": "OpenAPI 3.0.3 specification for this Action Hub.",
                    "responses": {"200": {"description": "OpenAPI JSON document."}},
                }
            },
            "/docs": {
                "get": {
                    "summary": "Interactive API docs, action tester, and live batch inspector.",
                    "responses": {"200": {"description": "HTML documentation UI."}},
                }
            },
            "/": {
                "get": {
                    "summary": "Redirect browsers to /docs.",
                    "responses": {"302": {"description": "Redirect to /docs."}},
                },
                "post": {
                    "summary": "Discover available Looker integrations and parameters.",
                    "security": token_security,
                    "responses": {
                        "200": {"description": "Looker Action Hub integration list."},
                        "401": {"description": "Unauthorized."},
                    },
                },
            },
            "/api/batches": {
                "get": {
                    "summary": "List recent query action batches (live cache merged with BigQuery).",
                    "security": token_security,
                    "parameters": [
                        {
                            "name": "limit",
                            "in": "query",
                            "required": False,
                            "schema": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
                        }
                    ],
                    "responses": {
                        "200": {"description": "Recent query action batches."},
                        "401": {"description": "Unauthorized."},
                    },
                }
            },
            "/api/batches/{batch_id}": {
                "get": {
                    "summary": "Get a query action batch summary and preview of its saved rows.",
                    "security": token_security,
                    "parameters": [
                        {
                            "name": "batch_id",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string", "format": "uuid"},
                        }
                    ],
                    "responses": {
                        "200": {"description": "Batch summary and rows preview."},
                        "400": {"description": "Invalid batch_id UUID."},
                        "401": {"description": "Unauthorized."},
                        "404": {"description": "Batch not found."},
                    },
                }
            },
            "/actions/{action_name}/form": {
                "post": {
                    "summary": "Return dynamic Looker form fields for the given action.",
                    "security": token_security,
                    "parameters": [
                        {
                            "name": "action_name",
                            "in": "path",
                            "required": True,
                            "schema": {
                                "type": "string",
                                "enum": list(ALL_ACTION_NAMES),
                            },
                        }
                    ],
                    "responses": {
                        "200": {"description": "Looker form field definitions."},
                        "401": {"description": "Unauthorized."},
                        "404": {"description": "Unknown action."},
                    },
                }
            },
            "/actions/{action_name}/execute": {
                "post": {
                    "summary": "Execute a Looker cell or query action and write to BigQuery.",
                    "security": token_security,
                    "parameters": [
                        {
                            "name": "action_name",
                            "in": "path",
                            "required": True,
                            "schema": {
                                "type": "string",
                                "enum": list(ALL_ACTION_NAMES),
                            },
                        }
                    ],
                    "responses": {
                        "200": {"description": "Action executed and written to BigQuery."},
                        "400": {"description": "Invalid Looker payload or form data."},
                        "401": {"description": "Unauthorized."},
                        "404": {"description": "Unknown action."},
                        "413": {"description": "Payload or download exceeds size limit."},
                        "502": {"description": "BigQuery write or Looker download failed."},
                    },
                }
            },
        },
    }


logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
app = create_app()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))

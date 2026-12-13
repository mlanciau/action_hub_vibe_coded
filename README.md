# Looker BigQuery Action Hub

A lightweight Python (Flask) Looker Action Hub supporting cell-level and
query-level write-back to BigQuery, plus an interactive tester and live batch
inspector at `/docs`.

## Actions

| Action name | Type | Delivery | Formats | Purpose |
| --- | --- | --- | --- | --- |
| `bigquery_cell_capture` | `cell` | `push` | — | Save a single cell (tagged `bigquery_write`) + form to BigQuery. |
| `bigquery_query_sql_capture` | `query` | `push` | `json_detail` | Save only the generated SQL for an Explore query. |
| `bigquery_query_batch_action` | `query` | `push` | `json_detail`, `json`, `csv` | Save full query result rows + interactive form inputs and metadata. |
| `bigquery_query_stream_action` | `query` | `url` | `csv`, `json`, `json_detail` | Fetch Looker's one-time `download_url` (supports *All Results*) and save rows. |

Both `bigquery_query_batch_action` and `bigquery_query_stream_action` serve an
interactive `/form` whose fields adapt to `action_type`:

- `flag_for_review` → `priority`, optional `assignee`
- `launch_campaign` → `campaign_name`, `channel`
- `approve_batch` → `approval_status`
- `export_snapshot` → `snapshot_label`

All actions authenticate with Looker's `Authorization: Token token="<ACTION_HUB_TOKEN>"`
header and use Application Default Credentials (ADC) to write to BigQuery.

## BigQuery tables

### Legacy cell / SQL table

```sql
CREATE TABLE IF NOT EXISTS `your-project.your_dataset.looker_cell_actions` (
  inserted_at TIMESTAMP NOT NULL,
  field_value STRING,
  generated_sql STRING,
  category STRING,
  notes STRING,
  looker_instance STRING,
  looker_user_id STRING
);
```

### Query-result action tables

```sql
CREATE TABLE IF NOT EXISTS `your-project.your_dataset.query_action_batches` (
  batch_id STRING NOT NULL,
  executed_at TIMESTAMP NOT NULL,
  action_name STRING NOT NULL,
  delivery_mode STRING NOT NULL,
  action_type STRING NOT NULL,
  form_params_json STRING,
  actor_email STRING,
  actor_id STRING,
  looker_instance STRING,
  scheduled_plan_id STRING,
  scheduled_plan_title STRING,
  content_type STRING,
  content_url STRING,
  query_id STRING,
  model STRING,
  explore STRING,
  filters_json STRING,
  fields_json STRING,
  generated_sql STRING,
  attachment_format STRING,
  row_count INT64 NOT NULL,
  rows_inserted INT64 NOT NULL,
  rows_truncated BOOL NOT NULL,
  status STRING NOT NULL
)
PARTITION BY DATE(executed_at)
CLUSTER BY action_name, action_type;

CREATE TABLE IF NOT EXISTS `your-project.your_dataset.query_action_rows` (
  batch_id STRING NOT NULL,
  row_index INT64 NOT NULL,
  executed_at TIMESTAMP NOT NULL,
  action_name STRING NOT NULL,
  action_type STRING NOT NULL,
  actor_email STRING,
  row_data_json STRING NOT NULL,
  row_rendered_json STRING,
  tagged_fields_json STRING
)
PARTITION BY DATE(executed_at)
CLUSTER BY batch_id, action_type;
```

## Environment variables

- `ACTION_HUB_BASE_URL` *(required)*: Public HTTPS base URL of the hub (no trailing slash).
- `ACTION_HUB_TOKEN` *(required)*: Shared secret mounted from Secret Manager; matched against `Authorization: Token token="..."`.
- `ACTION_HUB_LABEL`: Display label shown in Looker Admin > Actions.
- `ALLOWED_LOOKER_HOST`: Comma-separated allowlist of Looker hostnames permitted for `bigquery_query_stream_action` `download_url` fetches (HTTPS only; fails closed when unset).
- `DEFAULT_BQ_PROJECT`, `DEFAULT_BQ_DATASET`, `DEFAULT_BQ_BATCHES_TABLE`, `DEFAULT_BQ_ROWS_TABLE`: Optional table coordinates used by the token-gated `/api/batches` inspector to merge persisted BigQuery rows (via `tabledata.list`, no `bigquery.jobUser` required) with the live in-memory cache.
- `MAX_QUERY_ACTION_ROWS`: Max rows written per batch (default `5000`).
- `RATE_LIMIT_PER_MINUTE`: Per-IP sliding-window limit (default `120`).

## Run locally

```sh
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
export ACTION_HUB_BASE_URL="https://your-public-host.example"
export ACTION_HUB_TOKEN="replace-with-a-long-random-token"
export ALLOWED_LOOKER_HOST="your-instance.looker.app"
python3 app.py
```

## Verify

```sh
python3 -m unittest discover -s tests
```

## Endpoints

- `GET /` — redirects to `/docs` (public).
- `GET /health` — health check (public).
- `GET /docs` — interactive tester, live query action inspector, and OpenAPI docs (public shell; API calls require `ACTION_HUB_TOKEN`, kept in browser memory only).
- `GET /openapi.json` — OpenAPI 3.0.3 spec (public).
- `POST /` — Looker Action Hub discovery (token required).
- `POST /actions/<action_name>/form` — dynamic form schema (token required).
- `POST /actions/<action_name>/execute` — execute action (token required).
- `GET /api/batches` and `GET /api/batches/<batch_id>` — recent query action batches and row previews (token required).

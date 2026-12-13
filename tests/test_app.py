import base64
import json
import os
import unittest
import uuid
from unittest.mock import patch

from app import CATEGORY_OPTIONS, QUERY_ACTION_NAME, create_app
from query_actions import (
    QUERY_BATCH_ACTION_NAME,
    QUERY_STREAM_ACTION_NAME,
    QueryActionError,
    validate_download_url,
)


class FakeBigQueryClient:
    def __init__(self, errors=None, errors_by_table=None, list_rows_by_table=None):
        self.errors = errors or []
        self.errors_by_table = errors_by_table or {}
        self.list_rows_by_table = list_rows_by_table or {}
        self.inserted_table = None
        self.inserted_rows = None
        self.inserts: list[tuple[str, list[dict]]] = []

    def insert_rows_json(self, table_id, rows):
        self.inserted_table = table_id
        self.inserted_rows = rows
        self.inserts.append((table_id, list(rows)))
        if table_id in self.errors_by_table:
            return self.errors_by_table[table_id]
        return self.errors

    def list_rows(self, table_id, max_results=None):
        rows = self.list_rows_by_table.get(table_id, [])
        return rows[:max_results] if max_results is not None else rows


class ActionHubTest(unittest.TestCase):
    def setUp(self):
        self.client = FakeBigQueryClient()
        self.client_project_id: str | None = None
        self.fetched_urls: list[str] = []
        self.download_response: tuple[bytes, str] = (b"", "application/json")

        def client_factory(project_id):
            self.client_project_id = project_id
            return self.client

        def fake_fetcher(url, allowed_hosts, max_bytes, timeout_seconds):
            validate_download_url(url, allowed_hosts)
            self.fetched_urls.append(url)
            return self.download_response

        self.app = create_app(client_factory, download_fetcher=fake_fetcher)
        self.app.config["TESTING"] = True
        self.http = self.app.test_client()
        self.environment = patch.dict(
            os.environ,
            {
                "ACTION_HUB_BASE_URL": "https://actions.example.test/",
                "ACTION_HUB_TOKEN": "test-token",
                "ALLOWED_LOOKER_HOST": "looker.example.test",
            },
            clear=False,
        )
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.headers = {"Authorization": 'Token token="test-token"'}

    def _batch_settings(self):
        return {
            "project_id": "demo-project",
            "dataset_id": "writeback",
            "batches_table_id": "query_action_batches",
            "rows_table_id": "query_action_rows",
            "actor_email": "alice@example.com",
            "actor_id": "42",
        }

    def test_action_metadata_is_cell_scoped_and_tagged(self):
        response = self.http.post("/", headers=self.headers)

        self.assertEqual(response.status_code, 200)
        integrations = response.get_json()["integrations"]
        self.assertEqual(len(integrations), 4)
        action = integrations[0]
        self.assertEqual(action["supported_action_types"], ["cell"])
        self.assertEqual(action["required_fields"], [{"tag": "bigquery_write"}])
        self.assertEqual(
            action["form_url"],
            "https://actions.example.test/actions/bigquery_cell_capture/form",
        )
        user_id_param = next(
            param for param in action["params"] if param["name"] == "looker_user_id"
        )
        self.assertEqual(user_id_param["user_attribute_name"], "id")
        self.assertTrue(user_id_param["required"])

        query_action = integrations[1]
        self.assertEqual(query_action["name"], QUERY_ACTION_NAME)
        self.assertEqual(query_action["supported_action_types"], ["query"])
        self.assertEqual(query_action["supported_formats"], ["json_detail"])
        self.assertEqual(query_action["required_fields"], [])

        batch_action = integrations[2]
        self.assertEqual(batch_action["name"], QUERY_BATCH_ACTION_NAME)
        self.assertEqual(batch_action["supported_action_types"], ["query"])
        self.assertEqual(batch_action["supported_download_settings"], ["push"])
        self.assertEqual(batch_action["supported_formats"], ["json_detail", "json", "csv"])
        email_param = next(p for p in batch_action["params"] if p["name"] == "actor_email")
        self.assertEqual(email_param["user_attribute_name"], "email")
        self.assertFalse(email_param["required"])

        stream_action = integrations[3]
        self.assertEqual(stream_action["name"], QUERY_STREAM_ACTION_NAME)
        self.assertEqual(stream_action["supported_action_types"], ["query"])
        self.assertEqual(stream_action["supported_download_settings"], ["url"])
        self.assertEqual(stream_action["supported_formats"], ["csv", "json", "json_detail"])

    def test_form_has_custom_category_and_notes_fields(self):
        response = self.http.post(
            "/actions/bigquery_cell_capture/form",
            json={"form_params": {"category": "follow_up", "notes": "Check this"}},
            headers=self.headers,
        )

        fields = response.get_json()["fields"]
        self.assertEqual(fields[0]["default"], "follow_up")
        self.assertEqual(
            fields[0]["options"],
            [{"name": name, "label": label} for name, label in CATEGORY_OPTIONS],
        )
        self.assertEqual(fields[1]["default"], "Check this")

    def test_query_batch_form_is_interactive_and_branches(self):
        default_resp = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/form",
            json={},
            headers=self.headers,
        )
        self.assertEqual(default_resp.status_code, 200)
        default_fields = default_resp.get_json()["fields"]
        self.assertTrue(default_fields[0]["interactive"])
        self.assertEqual(
            [f["name"] for f in default_fields],
            ["action_type", "priority", "assignee", "notes"],
        )

        campaign_resp = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/form",
            json={"form_params": {"action_type": "launch_campaign", "channel": "sms"}},
            headers=self.headers,
        )
        campaign_fields = campaign_resp.get_json()["fields"]
        self.assertEqual(
            [f["name"] for f in campaign_fields],
            ["action_type", "campaign_name", "channel", "notes"],
        )
        self.assertEqual(campaign_fields[2]["default"], "sms")

        approve_resp = self.http.post(
            f"/actions/{QUERY_STREAM_ACTION_NAME}/form",
            json={"form_params": {"action_type": "approve_batch"}},
            headers=self.headers,
        )
        self.assertEqual(
            [f["name"] for f in approve_resp.get_json()["fields"]],
            ["action_type", "approval_status", "notes"],
        )

        snap_resp = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/form",
            json={"form_params": {"action_type": "export_snapshot"}},
            headers=self.headers,
        )
        self.assertEqual(
            [f["name"] for f in snap_resp.get_json()["fields"]],
            ["action_type", "snapshot_label", "notes"],
        )

    def test_form_handles_non_object_refresh_payload(self):
        response = self.http.post(
            "/actions/bigquery_cell_capture/form",
            data="[]",
            content_type="application/json",
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["fields"][0]["default"], "review")

    def test_execute_inserts_cell_and_form_data(self):
        response = self.http.post(
            "/actions/bigquery_cell_capture/execute",
            json={
                "type": "cell",
                "data": {
                    "value": "customer-42",
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                    "looker_user_id": "77",
                },
                "form_params": {"category": "review", "notes": "Verify this row"},
            },
            headers={**self.headers, "X-Looker-Instance": "looker.example.test"},
        )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["looker"]["success"])
        self.assertEqual(
            self.client.inserted_table,
            "demo-project.feedback.looker_cell_actions",
        )
        self.assertEqual(self.client_project_id, "demo-project")
        assert self.client.inserted_rows is not None
        row = self.client.inserted_rows[0]
        self.assertEqual(row["field_value"], "customer-42")
        self.assertEqual(row["category"], "review")
        self.assertEqual(row["notes"], "Verify this row")
        self.assertEqual(row["looker_instance"], "looker.example.test")
        self.assertEqual(row["looker_user_id"], "77")
        self.assertIsNone(row["generated_sql"])
        self.assertTrue(row["inserted_at"].endswith("+00:00"))

    def test_execute_query_inserts_generated_sql(self):
        sql = "SELECT customer_id FROM customers"
        response = self.http.post(
            f"/actions/{QUERY_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": {
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                },
                "attachment": {
                    "mimetype": "application/json",
                    "extension": "json",
                    "data": {"sql": sql},
                },
                "form_params": {"category": "review", "notes": "Explore query"},
            },
            headers={**self.headers, "X-Looker-Instance": "looker.example.test"},
        )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["looker"]["success"])
        assert self.client.inserted_rows is not None
        row = self.client.inserted_rows[0]
        self.assertIsNone(row["field_value"])
        self.assertIsNone(row["looker_user_id"])
        self.assertEqual(row["generated_sql"], sql)
        self.assertEqual(row["category"], "review")

    def test_execute_query_batch_json_detail_writes_rows_and_batch(self):
        payload = {
            "type": "query",
            "data": self._batch_settings(),
            "scheduled_plan": {
                "scheduled_plan_id": 99,
                "title": "Returned Orders",
                "type": "Look",
                "url": "https://looker.example.test/looks/12",
                "query_id": 321,
                "query": {
                    "model": "basic_ecomm",
                    "view": "basic_order_items",
                    "filters": {"basic_order_items.status": "Returned"},
                },
            },
            "attachment": {
                "mimetype": "application/json",
                "extension": "json",
                "data": {
                    "sql": "SELECT order_id, email FROM orders",
                    "fields": {
                        "dimensions": [
                            {"name": "orders.id", "label": "Order ID", "type": "number", "tags": []},
                            {"name": "users.email", "label": "Email", "type": "string", "tags": ["email"]},
                        ],
                        "measures": [
                            {"name": "orders.amount", "label": "Amount", "type": "sum", "tags": []},
                        ],
                    },
                    "data": [
                        {
                            "orders.id": {"value": 1},
                            "users.email": {"value": "u1@example.com"},
                            "orders.amount": {"value": 12.5, "rendered": "$12.50"},
                        },
                        {
                            "orders.id": {"value": 2},
                            "users.email": {"value": "u2@example.com"},
                            "orders.amount": {"value": 9.0, "rendered": "$9.00"},
                        },
                    ],
                },
            },
            "form_params": {
                "action_type": "flag_for_review",
                "priority": "high",
                "assignee": "ops@example.com",
                "notes": "Investigate returns",
            },
        }

        response = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json=payload,
            headers={**self.headers, "X-Looker-Instance": "looker.example.test"},
        )

        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        self.assertTrue(body["looker"]["success"])
        self.assertIn("2 row(s)", body["looker"]["message"])
        self.assertEqual(len(self.client.inserts), 2)

        rows_table, inserted_rows = self.client.inserts[0]
        batches_table, inserted_batches = self.client.inserts[1]
        self.assertEqual(rows_table, "demo-project.writeback.query_action_rows")
        self.assertEqual(batches_table, "demo-project.writeback.query_action_batches")
        self.assertEqual(len(inserted_rows), 2)
        self.assertEqual(len(inserted_batches), 1)

        batch = inserted_batches[0]
        self.assertEqual(batch["delivery_mode"], "push")
        self.assertEqual(batch["attachment_format"], "json_detail")
        self.assertEqual(batch["action_type"], "flag_for_review")
        self.assertEqual(batch["row_count"], 2)
        self.assertEqual(batch["rows_inserted"], 2)
        self.assertFalse(batch["rows_truncated"])
        self.assertEqual(batch["actor_email"], "alice@example.com")
        self.assertEqual(batch["actor_id"], "42")
        self.assertEqual(batch["model"], "basic_ecomm")
        self.assertEqual(batch["explore"], "basic_order_items")
        self.assertEqual(batch["generated_sql"], "SELECT order_id, email FROM orders")

        first_row = inserted_rows[0]
        self.assertEqual(first_row["batch_id"], batch["batch_id"])
        self.assertEqual(
            json.loads(first_row["row_data_json"]),
            {"orders.id": 1, "users.email": "u1@example.com", "orders.amount": 12.5},
        )
        self.assertEqual(
            json.loads(first_row["row_rendered_json"]),
            {"orders.amount": "$12.50"},
        )
        self.assertEqual(
            json.loads(first_row["tagged_fields_json"]),
            {"email": {"users.email": "u1@example.com"}},
        )

    def test_execute_query_batch_supports_csv_base64_and_json_formats(self):
        csv_bytes = "\ufeffOrder ID,Status\n10,Shipped\n11,Returned\n".encode("utf-8")
        csv_b64 = base64.b64encode(csv_bytes).decode("ascii")
        resp_csv = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": self._batch_settings(),
                "attachment": {
                    "mimetype": "text/csv;base64",
                    "extension": "csv",
                    "data": csv_b64,
                },
                "form_params": {
                    "action_type": "export_snapshot",
                    "snapshot_label": "snap-1",
                },
            },
            headers=self.headers,
        )
        self.assertEqual(resp_csv.status_code, 200)
        batch_csv = self.client.inserts[-1][1][0]
        self.assertEqual(batch_csv["attachment_format"], "csv")
        self.assertEqual(batch_csv["rows_inserted"], 2)

        resp_json_obj = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": self._batch_settings(),
                "attachment": {
                    "mimetype": "application/json",
                    "extension": "json",
                    "data": {"data": [{"a": 1}, {"a": 2}]},
                },
                "form_params": {
                    "action_type": "approve_batch",
                    "approval_status": "approved",
                },
            },
            headers=self.headers,
        )
        self.assertEqual(resp_json_obj.status_code, 200)
        self.assertEqual(self.client.inserts[-1][1][0]["attachment_format"], "json")

        resp_json_list = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": self._batch_settings(),
                "attachment": {
                    "mimetype": "application/json",
                    "extension": "json",
                    "data": json.dumps([{"a": 1}]),
                },
                "form_params": {
                    "action_type": "launch_campaign",
                    "campaign_name": "winback",
                    "channel": "email",
                },
            },
            headers=self.headers,
        )
        self.assertEqual(resp_json_list.status_code, 200)
        self.assertEqual(self.client.inserts[-1][1][0]["attachment_format"], "json")

    def test_execute_query_batch_validates_conditional_form_fields(self):
        resp = self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": self._batch_settings(),
                "attachment": {"mimetype": "application/json", "data": [{"a": 1}]},
                "form_params": {"action_type": "launch_campaign", "channel": "email"},
            },
            headers=self.headers,
        )
        self.assertEqual(resp.status_code, 400)
        self.assertIn("campaign_name", resp.get_json()["looker"]["validation_errors"])
        self.assertEqual(self.client.inserts, [])

    def test_execute_query_batch_truncates_and_chunks(self):
        with patch.dict(os.environ, {"MAX_QUERY_ACTION_ROWS": "3"}):
            resp = self.http.post(
                f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
                json={
                    "type": "query",
                    "data": self._batch_settings(),
                    "attachment": {
                        "mimetype": "application/json",
                        "data": [{"n": i} for i in range(5)],
                    },
                    "form_params": {"action_type": "flag_for_review", "priority": "low"},
                },
                headers=self.headers,
            )
        self.assertEqual(resp.status_code, 200)
        batch = self.client.inserts[-1][1][0]
        self.assertEqual(batch["row_count"], 5)
        self.assertEqual(batch["rows_inserted"], 3)
        self.assertTrue(batch["rows_truncated"])
        self.assertIn("truncated", resp.get_json()["looker"]["message"])

    def test_execute_query_stream_fetches_allowlisted_url_and_redacts_log(self):
        self.download_response = (
            b"id,status\n1,Returned\n2,Cancelled\n",
            "text/csv; charset=utf-8",
        )
        secret_url = "https://looker.example.test/downloads/supersecret40chartoken"
        with self.assertLogs("app", level="INFO") as captured:
            resp = self.http.post(
                f"/actions/{QUERY_STREAM_ACTION_NAME}/execute",
                json={
                    "type": "query",
                    "data": self._batch_settings(),
                    "scheduled_plan": {"title": "All Returns", "download_url": secret_url},
                    "form_params": {"action_type": "flag_for_review", "priority": "critical"},
                },
                headers=self.headers,
            )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(self.fetched_urls, [secret_url])
        batch = self.client.inserts[-1][1][0]
        self.assertEqual(batch["delivery_mode"], "url")
        self.assertEqual(batch["attachment_format"], "csv")
        self.assertEqual(batch["rows_inserted"], 2)
        self.assertNotIn("supersecret40chartoken", "\n".join(captured.output))

    def test_execute_query_stream_blocks_disallowed_or_http_urls(self):
        for bad_url in (
            "http://looker.example.test/downloads/abc",
            "https://evil.example.com/downloads/abc",
            "https://user:pass@looker.example.test/downloads/abc",
        ):
            resp = self.http.post(
                f"/actions/{QUERY_STREAM_ACTION_NAME}/execute",
                json={
                    "type": "query",
                    "data": self._batch_settings(),
                    "scheduled_plan": {"download_url": bad_url},
                    "form_params": {"action_type": "flag_for_review"},
                },
                headers=self.headers,
            )
            self.assertEqual(resp.status_code, 400, msg=bad_url)
        self.assertEqual(self.fetched_urls, [])

        with self.assertRaises(QueryActionError) as ctx:
            validate_download_url("https://looker.example.test/downloads/abc", set())
        self.assertEqual(ctx.exception.status_code, 503)

    def test_inspector_api_requires_auth_and_merges_memory_and_bigquery(self):
        self.assertEqual(self.http.get("/api/batches").status_code, 401)
        self.assertEqual(self.http.get("/api/batches/not-a-uuid", headers=self.headers).status_code, 400)

        self.http.post(
            f"/actions/{QUERY_BATCH_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": self._batch_settings(),
                "attachment": {"mimetype": "application/json", "data": [{"k": "v"}]},
                "form_params": {"action_type": "flag_for_review", "priority": "medium"},
            },
            headers=self.headers,
        )
        mem_batch_id = self.client.inserts[-1][1][0]["batch_id"]

        old_id = str(uuid.uuid4())
        self.client.list_rows_by_table["demo-project.writeback.query_action_batches"] = [
            {
                "batch_id": old_id,
                "executed_at": "2026-01-01T00:00:00+00:00",
                "action_name": QUERY_BATCH_ACTION_NAME,
                "delivery_mode": "push",
                "action_type": "export_snapshot",
                "row_count": 1,
                "rows_inserted": 1,
                "rows_truncated": False,
                "status": "success",
            }
        ]
        self.client.list_rows_by_table["demo-project.writeback.query_action_rows"] = [
            {"batch_id": old_id, "row_index": 0, "row_data_json": '{"old":true}'}
        ]

        with patch.dict(
            os.environ,
            {
                "DEFAULT_BQ_PROJECT": "demo-project",
                "DEFAULT_BQ_DATASET": "writeback",
                "DEFAULT_BQ_BATCHES_TABLE": "query_action_batches",
                "DEFAULT_BQ_ROWS_TABLE": "query_action_rows",
            },
        ):
            list_resp = self.http.get("/api/batches", headers=self.headers)
            self.assertEqual(list_resp.status_code, 200)
            batches = list_resp.get_json()["batches"]
            self.assertEqual([b["batch_id"] for b in batches], [mem_batch_id, old_id])
            self.assertEqual(batches[0]["source"], "memory")
            self.assertEqual(batches[1]["source"], "bigquery")

            mem_detail = self.http.get(f"/api/batches/{mem_batch_id}", headers=self.headers)
            self.assertEqual(mem_detail.status_code, 200)
            self.assertEqual(mem_detail.get_json()["source"], "memory")
            self.assertEqual(len(mem_detail.get_json()["rows"]), 1)

            bq_detail = self.http.get(f"/api/batches/{old_id}", headers=self.headers)
            self.assertEqual(bq_detail.status_code, 200)
            self.assertEqual(bq_detail.get_json()["source"], "bigquery")
            self.assertEqual(bq_detail.get_json()["rows"][0]["row_data_json"], '{"old":true}')

    def test_action_request_logs_non_secret_fields_and_redacts_secrets(self):
        sql = "SELECT customer_id FROM customers"
        with self.assertLogs("app", level="INFO") as captured:
            form_response = self.http.post(
                "/actions/bigquery_query_sql_capture/form",
                json={
                    "form_params": {"notes": "Looker form note"},
                    "state": {"access_token": "form-access-secret"},
                },
                headers=self.headers,
            )
            execute_response = self.http.post(
                f"/actions/{QUERY_ACTION_NAME}/execute",
                json={
                    "type": "query",
                    "data": {
                        "project_id": "demo-project",
                        "dataset_id": "feedback",
                        "table_id": "looker_cell_actions",
                        "looker_action_token": "payload-action-secret",
                    },
                    "attachment": {
                        "data": json.dumps(
                            {
                                "sql": sql,
                                "refresh_token": "attachment-refresh-secret",
                            }
                        ),
                    },
                    "form_params": {"category": "review", "notes": "Saved note"},
                },
                headers=self.headers,
            )

        self.assertEqual(form_response.status_code, 200)
        self.assertEqual(execute_response.status_code, 200)
        log_output = "\n".join(captured.output)
        self.assertIn('"endpoint":"form"', log_output)
        self.assertIn('"endpoint":"execute"', log_output)
        self.assertIn(sql, log_output)
        self.assertIn("Looker form note", log_output)
        self.assertIn("Saved note", log_output)
        self.assertIn("[REDACTED]", log_output)
        for secret in (
            "test-token",
            "form-access-secret",
            "payload-action-secret",
            "attachment-refresh-secret",
        ):
            self.assertNotIn(secret, log_output)

    def test_execute_query_accepts_json_string_attachment(self):
        sql = "SELECT order_id FROM orders"
        response = self.http.post(
            f"/actions/{QUERY_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": {
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                },
                "attachment": {
                    "mimetype": "application/json",
                    "extension": "json",
                    "data": f'{{"sql":"{sql}"}}',
                },
                "form_params": {"category": "review"},
            },
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 200)
        assert self.client.inserted_rows is not None
        self.assertEqual(self.client.inserted_rows[0]["generated_sql"], sql)

    def test_execute_query_rejects_attachment_without_sql(self):
        response = self.http.post(
            f"/actions/{QUERY_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": {
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                },
                "attachment": {
                    "mimetype": "application/json",
                    "extension": "json",
                    "data": {"fields": {}, "data": []},
                },
                "form_params": {"category": "review"},
            },
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 400)
        self.assertIsNone(self.client.inserted_rows)

    def test_execute_rejects_invalid_category_without_writing(self):
        response = self.http.post(
            "/actions/bigquery_cell_capture/execute",
            json={
                "type": "cell",
                "data": {
                    "value": "customer-42",
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                },
                "form_params": {"category": "not-a-category"},
            },
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.get_json()["looker"]["success"])
        self.assertIsNone(self.client.inserted_rows)

    def test_execute_rejects_invalid_user_id_type(self):
        response = self.http.post(
            "/actions/bigquery_cell_capture/execute",
            json={
                "type": "cell",
                "data": {
                    "value": "customer-42",
                    "project_id": "demo-project",
                    "dataset_id": "feedback",
                    "table_id": "looker_cell_actions",
                    "looker_user_id": {"bad": "type"},
                },
                "form_params": {"category": "review"},
            },
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.get_json()["looker"]["success"])
        self.assertIsNone(self.client.inserted_rows)

    def test_action_api_rejects_invalid_token(self):
        response = self.http.post("/", headers={"Authorization": "Token token=wrong"})

        self.assertEqual(response.status_code, 401)

    def test_get_root_redirects_to_docs(self):
        response = self.http.get("/")
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response.headers.get("Location"), "/docs")

    def test_health_endpoint_is_unauthenticated(self):
        response = self.http.get("/health")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), {"status": "ok"})

    def test_docs_and_openapi_are_public_with_security_headers_and_no_secrets(self):
        docs_response = self.http.get("/docs")
        self.assertEqual(docs_response.status_code, 200)
        docs_html = docs_response.get_data(as_text=True)
        self.assertIn("Looker BigQuery Action Hub", docs_html)
        self.assertNotIn("test-token", docs_html)
        self.assertEqual(docs_response.headers.get("X-Content-Type-Options"), "nosniff")
        self.assertEqual(docs_response.headers.get("X-Frame-Options"), "DENY")
        self.assertEqual(docs_response.headers.get("Cache-Control"), "no-store")
        csp = docs_response.headers.get("Content-Security-Policy", "")
        self.assertIn("script-src 'self'", csp)
        self.assertNotIn("unsafe-inline", csp)

        docs_slash = self.http.get("/docs/")
        self.assertEqual(docs_slash.status_code, 200)

        js_response = self.http.get("/static/docs.js")
        self.assertEqual(js_response.status_code, 200)
        js_body = js_response.get_data(as_text=True)
        js_response.close()
        self.assertNotIn("innerHTML", js_body)
        self.assertNotIn("localStorage", js_body)
        self.assertNotIn("sessionStorage", js_body)

        css_response = self.http.get("/static/docs.css")
        self.assertEqual(css_response.status_code, 200)
        css_response.close()

        spec_response = self.http.get("/openapi.json")
        self.assertEqual(spec_response.status_code, 200)
        spec = spec_response.get_json()
        self.assertEqual(spec["openapi"], "3.0.3")
        self.assertIn("/actions/{action_name}/execute", spec["paths"])
        self.assertIn("/api/batches", spec["paths"])

    def test_execute_rejects_invalid_bigquery_identifiers(self):
        response = self.http.post(
            f"/actions/{QUERY_ACTION_NAME}/execute",
            json={
                "type": "query",
                "data": {
                    "project_id": "demo-project",
                    "dataset_id": "feedback;DROP",
                    "table_id": "looker_cell_actions",
                },
                "attachment": {"data": {"sql": "SELECT 1"}},
                "form_params": {"category": "review"},
            },
            headers=self.headers,
        )

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.get_json()["looker"]["success"])
        self.assertIsNone(self.client.inserted_rows)

    def test_disallowed_method_and_rate_limit_are_enforced(self):
        trace_response = self.http.open("/", method="TRACE", headers=self.headers)
        self.assertEqual(trace_response.status_code, 405)

        limited_app = create_app(lambda _project_id: self.client, rate_limit_per_minute=2)
        limited_client = limited_app.test_client()
        self.assertEqual(limited_client.get("/health").status_code, 200)
        self.assertEqual(limited_client.get("/health").status_code, 200)
        self.assertEqual(limited_client.get("/health").status_code, 429)


if __name__ == "__main__":
    unittest.main()

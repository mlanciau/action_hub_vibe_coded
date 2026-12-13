(function () {
  "use strict";

  const SAMPLE_SQL = [
    "SELECT",
    "  transactions.block_hash AS transactions_block_hash,",
    "  transactions.block_number AS transactions_block_number",
    "FROM `bigquery-public-data.crypto_bitcoin.transactions` AS transactions",
    "WHERE transactions.block_timestamp_month > '2018-01-01'",
    "LIMIT 5",
  ].join("\n");

  const SAMPLE_JSON_DETAIL = JSON.stringify(
    {
      sql: "SELECT order_id, status, sale_price, email FROM `bigquery-public-data.thelook_ecommerce.order_items` LIMIT 3",
      fields: {
        dimensions: [
          { name: "basic_order_items.order_id", label: "Order ID", type: "number", tags: ["order_id"] },
          { name: "basic_order_items.status", label: "Status", type: "string", tags: [] },
          { name: "basic_order_items.sale_price", label: "Sale Price", type: "number", tags: [] },
          { name: "basic_users.email", label: "Email", type: "string", tags: ["email"] },
        ],
        measures: [],
      },
      data: [
        {
          "basic_order_items.order_id": { value: 101 },
          "basic_order_items.status": { value: "Returned" },
          "basic_order_items.sale_price": { value: 82.46, rendered: "$82.46" },
          "basic_users.email": { value: "alice@example.net" },
        },
        {
          "basic_order_items.order_id": { value: 102 },
          "basic_order_items.status": { value: "Returned" },
          "basic_order_items.sale_price": { value: 46.96, rendered: "$46.96" },
          "basic_users.email": { value: "bob@example.net" },
        },
        {
          "basic_order_items.order_id": { value: 103 },
          "basic_order_items.status": { value: "Cancelled" },
          "basic_order_items.sale_price": { value: 129.0, rendered: "$129.00" },
          "basic_users.email": { value: "carol@example.net" },
        },
      ],
    },
    null,
    2
  );

  const SAMPLE_JSON = JSON.stringify(
    [
      { "basic_order_items.order_id": 101, "basic_order_items.status": "Returned", "basic_order_items.sale_price": 82.46, "basic_users.email": "alice@example.net" },
      { "basic_order_items.order_id": 102, "basic_order_items.status": "Returned", "basic_order_items.sale_price": 46.96, "basic_users.email": "bob@example.net" },
    ],
    null,
    2
  );

  const SAMPLE_CSV = [
    "Order ID,Status,Sale Price,Email",
    "101,Returned,82.46,alice@example.net",
    "102,Returned,46.96,bob@example.net",
    "103,Cancelled,129.00,carol@example.net",
  ].join("\n");

  const tokenInput = document.getElementById("tokenInput");
  const toggleTokenBtn = document.getElementById("toggleTokenBtn");
  const checkHealthBtn = document.getElementById("checkHealthBtn");
  const listActionsBtn = document.getElementById("listActionsBtn");
  const healthBadge = document.getElementById("healthBadge");
  const authOutputWrap = document.getElementById("authOutputWrap");
  const authStatusBadge = document.getElementById("authStatusBadge");
  const authLatency = document.getElementById("authLatency");
  const authOutput = document.getElementById("authOutput");

  const inspectorBadge = document.getElementById("inspectorBadge");
  const inspectorWarning = document.getElementById("inspectorWarning");
  const autoRefreshToggle = document.getElementById("autoRefreshToggle");
  const refreshBatchesBtn = document.getElementById("refreshBatchesBtn");
  const batchesTableBody = document.getElementById("batchesTableBody");
  const batchDetailWrap = document.getElementById("batchDetailWrap");
  const batchDetailTitle = document.getElementById("batchDetailTitle");
  const batchDetailSource = document.getElementById("batchDetailSource");
  const batchMetaOutput = document.getElementById("batchMetaOutput");
  const batchSqlOutput = document.getElementById("batchSqlOutput");
  const batchRowsMeta = document.getElementById("batchRowsMeta");
  const batchRowsTableWrap = document.getElementById("batchRowsTableWrap");

  const actionSelect = document.getElementById("actionSelect");
  const modeBadge = document.getElementById("modeBadge");
  const lookerInstanceInput = document.getElementById("lookerInstanceInput");

  const legacyDestSection = document.getElementById("legacyDestSection");
  const projectIdInput = document.getElementById("projectIdInput");
  const datasetIdInput = document.getElementById("datasetIdInput");
  const tableIdInput = document.getElementById("tableIdInput");
  const userIdInput = document.getElementById("userIdInput");

  const batchDestSection = document.getElementById("batchDestSection");
  const batchProjectInput = document.getElementById("batchProjectInput");
  const batchDatasetInput = document.getElementById("batchDatasetInput");
  const batchesTableInput = document.getElementById("batchesTableInput");
  const rowsTableInput = document.getElementById("rowsTableInput");
  const actorEmailInput = document.getElementById("actorEmailInput");
  const actorIdInput = document.getElementById("actorIdInput");

  const batchPushSection = document.getElementById("batchPushSection");
  const batchFormatSelect = document.getElementById("batchFormatSelect");
  const sampleBatchBtn = document.getElementById("sampleBatchBtn");
  const batchAttachmentInput = document.getElementById("batchAttachmentInput");
  const batchStreamSection = document.getElementById("batchStreamSection");
  const downloadUrlInput = document.getElementById("downloadUrlInput");

  const queryFieldsSection = document.getElementById("queryFieldsSection");
  const cellFieldsSection = document.getElementById("cellFieldsSection");
  const sqlInput = document.getElementById("sqlInput");
  const sampleQueryBtn = document.getElementById("sampleQueryBtn");
  const cellValueInput = document.getElementById("cellValueInput");

  const batchFormSection = document.getElementById("batchFormSection");
  const actionTypeSelect = document.getElementById("actionTypeSelect");
  const condField1Label = document.getElementById("condField1Label");
  const condField2Wrap = document.getElementById("condField2Wrap");
  const condField2Label = document.getElementById("condField2Label");
  const prioritySelect = document.getElementById("prioritySelect");
  const assigneeInput = document.getElementById("assigneeInput");
  const campaignNameInput = document.getElementById("campaignNameInput");
  const channelSelect = document.getElementById("channelSelect");
  const approvalStatusSelect = document.getElementById("approvalStatusSelect");
  const snapshotLabelInput = document.getElementById("snapshotLabelInput");
  const batchNotesInput = document.getElementById("batchNotesInput");

  const legacyFormSection = document.getElementById("legacyFormSection");
  const categorySelect = document.getElementById("categorySelect");
  const notesInput = document.getElementById("notesInput");

  const fetchFormBtn = document.getElementById("fetchFormBtn");
  const executeActionBtn = document.getElementById("executeActionBtn");
  const requestEndpointLabel = document.getElementById("requestEndpointLabel");
  const requestPreview = document.getElementById("requestPreview");
  const responseStatusBadge = document.getElementById("responseStatusBadge");
  const responseLatency = document.getElementById("responseLatency");
  const responseOutput = document.getElementById("responseOutput");
  const specVersionBadge = document.getElementById("specVersionBadge");
  const endpointsContainer = document.getElementById("endpointsContainer");

  let autoRefreshTimer = null;
  let selectedBatchId = null;

  function setBadge(el, text, kind) {
    el.textContent = text;
    el.className = "badge badge-" + kind;
  }

  function isBatchAction(name) {
    return name === "bigquery_query_batch_action" || name === "bigquery_query_stream_action";
  }

  function buildAuthHeaders(extraHeaders) {
    const headers = Object.assign({}, extraHeaders || {});
    const token = tokenInput.value;
    if (token) {
      headers.Authorization = 'Token token="' + token + '"';
    }
    const lookerInstance = lookerInstanceInput.value.trim();
    if (lookerInstance) {
      headers["X-Looker-Instance"] = lookerInstance;
    }
    return headers;
  }

  function getSampleForFormat(fmt) {
    if (fmt === "csv") {
      return SAMPLE_CSV;
    }
    if (fmt === "json") {
      return SAMPLE_JSON;
    }
    return SAMPLE_JSON_DETAIL;
  }

  function updateConditionalFormFields() {
    const t = actionTypeSelect.value;
    prioritySelect.classList.toggle("hidden", t !== "flag_for_review");
    campaignNameInput.classList.toggle("hidden", t !== "launch_campaign");
    approvalStatusSelect.classList.toggle("hidden", t !== "approve_batch");
    snapshotLabelInput.classList.toggle("hidden", t !== "export_snapshot");

    assigneeInput.classList.toggle("hidden", t !== "flag_for_review");
    channelSelect.classList.toggle("hidden", t !== "launch_campaign");
    condField2Wrap.classList.toggle("hidden", t !== "flag_for_review" && t !== "launch_campaign");

    if (t === "flag_for_review") {
      condField1Label.textContent = "Priority";
      condField2Label.textContent = "Assignee (optional)";
    } else if (t === "launch_campaign") {
      condField1Label.textContent = "Campaign name (required)";
      condField2Label.textContent = "Channel";
    } else if (t === "approve_batch") {
      condField1Label.textContent = "Decision";
    } else if (t === "export_snapshot") {
      condField1Label.textContent = "Snapshot label (required)";
    }
  }

  function buildBatchFormParams() {
    const t = actionTypeSelect.value;
    const fp = { action_type: t, notes: batchNotesInput.value };
    if (t === "flag_for_review") {
      fp.priority = prioritySelect.value;
      if (assigneeInput.value.trim()) {
        fp.assignee = assigneeInput.value.trim();
      }
    } else if (t === "launch_campaign") {
      fp.campaign_name = campaignNameInput.value.trim() || campaignNameInput.placeholder;
      fp.channel = channelSelect.value;
    } else if (t === "approve_batch") {
      fp.approval_status = approvalStatusSelect.value;
    } else if (t === "export_snapshot") {
      fp.snapshot_label = snapshotLabelInput.value.trim() || snapshotLabelInput.placeholder;
    }
    return fp;
  }

  function buildExecutePayload() {
    const actionName = actionSelect.value;
    if (isBatchAction(actionName)) {
      const data = {
        project_id: batchProjectInput.value.trim() || batchProjectInput.placeholder,
        dataset_id: batchDatasetInput.value.trim() || batchDatasetInput.placeholder,
        batches_table_id: batchesTableInput.value.trim() || batchesTableInput.placeholder,
        rows_table_id: rowsTableInput.value.trim() || rowsTableInput.placeholder,
      };
      const email = actorEmailInput.value.trim();
      if (email) {
        data.actor_email = email;
      }
      const aid = actorIdInput.value.trim();
      if (aid) {
        data.actor_id = aid;
      }
      const scheduledPlan = {
        title: "Docs Tester Sample Query",
        type: "Look",
        query: {
          model: "basic_ecomm",
          view: "basic_order_items",
          filters: { "basic_order_items.status": "Returned,Cancelled" },
        },
      };
      if (actionName === "bigquery_query_stream_action") {
        scheduledPlan.download_url = downloadUrlInput.value.trim() || downloadUrlInput.placeholder;
        return {
          type: "query",
          data: data,
          scheduled_plan: scheduledPlan,
          attachment: null,
          form_params: buildBatchFormParams(),
        };
      }
      const fmt = batchFormatSelect.value;
      const rawText = batchAttachmentInput.value || getSampleForFormat(fmt);
      let attachmentData = rawText;
      let mimetype = "text/csv";
      let extension = "csv";
      if (fmt !== "csv") {
        mimetype = "application/json";
        extension = "json";
        try {
          attachmentData = JSON.parse(rawText);
        } catch (_err) {
          attachmentData = rawText;
        }
      }
      return {
        type: "query",
        data: data,
        scheduled_plan: scheduledPlan,
        attachment: {
          mimetype: mimetype,
          extension: extension,
          data: attachmentData,
        },
        form_params: buildBatchFormParams(),
      };
    }

    const data = {
      project_id: projectIdInput.value.trim() || projectIdInput.placeholder,
      dataset_id: datasetIdInput.value.trim() || datasetIdInput.placeholder,
      table_id: tableIdInput.value.trim() || tableIdInput.placeholder,
    };
    const userId = userIdInput.value.trim();
    if (userId) {
      data.looker_user_id = userId;
    }
    const formParams = {
      category: categorySelect.value,
      notes: notesInput.value,
    };

    if (actionName === "bigquery_cell_capture") {
      data.value = cellValueInput.value || cellValueInput.placeholder;
      return { type: "cell", data: data, form_params: formParams };
    }

    return {
      type: "query",
      data: data,
      attachment: {
        mimetype: "application/json",
        extension: "json",
        data: { sql: sqlInput.value || SAMPLE_SQL },
      },
      form_params: formParams,
    };
  }

  function updateModeAndPreview() {
    const actionName = actionSelect.value;
    const isBatch = isBatchAction(actionName);
    const isPush = actionName === "bigquery_query_batch_action";
    const isStream = actionName === "bigquery_query_stream_action";
    const isCell = actionName === "bigquery_cell_capture";
    const isSql = actionName === "bigquery_query_sql_capture";

    batchDestSection.classList.toggle("hidden", !isBatch);
    legacyDestSection.classList.toggle("hidden", isBatch);
    batchPushSection.classList.toggle("hidden", !isPush);
    batchStreamSection.classList.toggle("hidden", !isStream);
    queryFieldsSection.classList.toggle("hidden", !isSql);
    cellFieldsSection.classList.toggle("hidden", !isCell);
    batchFormSection.classList.toggle("hidden", !isBatch);
    legacyFormSection.classList.toggle("hidden", isBatch);

    updateConditionalFormFields();

    const labels = {
      bigquery_query_batch_action: "Query Batch (Push)",
      bigquery_query_stream_action: "Query Batch (Streaming URL)",
      bigquery_query_sql_capture: "Query SQL Action",
      bigquery_cell_capture: "Cell Action",
    };
    setBadge(modeBadge, labels[actionName] || actionName, "info");
    requestEndpointLabel.textContent = "POST /actions/" + actionName + "/execute";
    requestPreview.textContent = JSON.stringify(buildExecutePayload(), null, 2);
  }

  async function callJsonEndpoint(url, options) {
    const started = performance.now();
    const response = await fetch(url, options);
    const elapsedMs = Math.round(performance.now() - started);
    const rawText = await response.text();
    let parsed = null;
    let parsedText = rawText;
    try {
      parsed = JSON.parse(rawText);
      parsedText = JSON.stringify(parsed, null, 2);
    } catch (_err) {
      // Leave plain text as-is when response is not JSON.
    }
    return {
      status: response.status,
      ok: response.ok,
      elapsedMs: elapsedMs,
      body: parsedText,
      json: parsed,
    };
  }

  function makeCell(text, className) {
    const td = document.createElement("td");
    if (className) {
      td.className = className;
    }
    td.textContent = text == null ? "" : String(text);
    return td;
  }

  function formatTimestamp(iso) {
    if (!iso) {
      return "-";
    }
    return String(iso).replace("T", " ").replace(/\.\d+/, "").replace("+00:00", "Z");
  }

  function renderEmptyBatches(message) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 10;
    td.className = "empty-cell";
    td.textContent = message;
    tr.appendChild(td);
    batchesTableBody.replaceChildren(tr);
  }

  function renderBatches(batches) {
    if (!batches.length) {
      renderEmptyBatches("No query action batches recorded yet. Send a Look from Looker or run a test below.");
      return;
    }
    const rows = batches.map(function (b) {
      const tr = document.createElement("tr");
      tr.className = "clickable-row" + (b.batch_id === selectedBatchId ? " selected-row" : "");
      tr.addEventListener("click", function () {
        loadBatchDetail(b.batch_id);
      });
      const shortId = String(b.batch_id || "").slice(0, 8);
      const title = b.scheduled_plan_title || (b.model && b.explore ? b.model + "." + b.explore : "-");
      const rowText = b.rows_truncated
        ? String(b.rows_inserted) + " / " + String(b.row_count)
        : String(b.rows_inserted != null ? b.rows_inserted : b.row_count);
      const actionShort = b.action_name === "bigquery_query_stream_action" ? "stream" : "batch";

      tr.appendChild(makeCell(formatTimestamp(b.executed_at), "mono"));
      tr.appendChild(makeCell(shortId, "mono"));
      tr.appendChild(makeCell(actionShort));
      tr.appendChild(makeCell(b.delivery_mode || "-"));
      tr.appendChild(makeCell(b.action_type || "-"));
      tr.appendChild(makeCell(title));
      tr.appendChild(makeCell(b.attachment_format || "-"));
      tr.appendChild(makeCell(rowText, "mono"));
      tr.appendChild(makeCell(b.actor_email || b.actor_id || "-"));

      const srcTd = document.createElement("td");
      const srcBadge = document.createElement("span");
      setBadge(srcBadge, b.source || "?", b.source === "bigquery" ? "ok" : "info");
      srcTd.appendChild(srcBadge);
      tr.appendChild(srcTd);
      return tr;
    });
    batchesTableBody.replaceChildren.apply(batchesTableBody, rows);
  }

  function renderRowsPreviewTable(rows) {
    if (!rows.length) {
      const p = document.createElement("p");
      p.className = "hint";
      p.textContent = "No rows saved for this batch.";
      batchRowsTableWrap.replaceChildren(p);
      return;
    }
    const parsedRows = rows.map(function (r) {
      try {
        return JSON.parse(r.row_data_json || "{}");
      } catch (_err) {
        return { raw: r.row_data_json };
      }
    });
    const cols = [];
    const seen = new Set();
    parsedRows.forEach(function (obj) {
      Object.keys(obj || {}).forEach(function (k) {
        if (!seen.has(k)) {
          seen.add(k);
          cols.push(k);
        }
      });
    });

    const table = document.createElement("table");
    table.className = "data-table";
    const thead = document.createElement("thead");
    const headTr = document.createElement("tr");
    const idxTh = document.createElement("th");
    idxTh.textContent = "#";
    headTr.appendChild(idxTh);
    cols.forEach(function (c) {
      const th = document.createElement("th");
      th.textContent = c;
      headTr.appendChild(th);
    });
    thead.appendChild(headTr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    parsedRows.forEach(function (obj, i) {
      const tr = document.createElement("tr");
      tr.appendChild(makeCell(rows[i].row_index != null ? rows[i].row_index : i, "mono"));
      cols.forEach(function (c) {
        const val = obj[c];
        const text = val !== null && typeof val === "object" ? JSON.stringify(val) : (val == null ? "" : String(val));
        tr.appendChild(makeCell(text));
      });
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    batchRowsTableWrap.replaceChildren(table);
  }

  async function refreshBatches() {
    if (!tokenInput.value) {
      setBadge(inspectorBadge, "Token required", "neutral");
      renderEmptyBatches("Paste ACTION_HUB_TOKEN above and click Refresh Batches.");
      return;
    }
    try {
      const res = await callJsonEndpoint("/api/batches?limit=25", {
        method: "GET",
        headers: buildAuthHeaders(),
      });
      if (!res.ok || !res.json) {
        setBadge(inspectorBadge, "HTTP " + res.status, "err");
        renderEmptyBatches("Failed to load batches: " + res.body);
        return;
      }
      const batches = res.json.batches || [];
      setBadge(inspectorBadge, batches.length + " batch(es) · " + res.elapsedMs + " ms", "ok");
      if (res.json.bq_warning) {
        inspectorWarning.textContent = res.json.bq_warning;
        inspectorWarning.classList.remove("hidden");
      } else {
        inspectorWarning.classList.add("hidden");
      }
      renderBatches(batches);
    } catch (err) {
      setBadge(inspectorBadge, "Network error", "err");
      renderEmptyBatches(String(err));
    }
  }

  async function loadBatchDetail(batchId) {
    selectedBatchId = batchId;
    try {
      const res = await callJsonEndpoint("/api/batches/" + encodeURIComponent(batchId), {
        method: "GET",
        headers: buildAuthHeaders(),
      });
      if (!res.ok || !res.json) {
        batchDetailWrap.classList.remove("hidden");
        batchDetailTitle.textContent = "Batch " + batchId.slice(0, 8);
        setBadge(batchDetailSource, "HTTP " + res.status, "err");
        batchMetaOutput.textContent = res.body;
        batchSqlOutput.textContent = "";
        batchRowsTableWrap.replaceChildren();
        return;
      }
      const batch = res.json.batch || {};
      const rows = res.json.rows || [];
      const meta = Object.assign({}, batch);
      delete meta.generated_sql;
      ["form_params_json", "filters_json", "fields_json"].forEach(function (k) {
        if (typeof meta[k] === "string") {
          try {
            meta[k.replace("_json", "")] = JSON.parse(meta[k]);
            delete meta[k];
          } catch (_err) {
            // Keep raw string.
          }
        }
      });
      batchDetailWrap.classList.remove("hidden");
      batchDetailTitle.textContent = "Batch " + String(batch.batch_id || batchId);
      setBadge(batchDetailSource, "source: " + (res.json.source || "?"), res.json.source === "bigquery" ? "ok" : "info");
      batchMetaOutput.textContent = JSON.stringify(meta, null, 2);
      batchSqlOutput.textContent = batch.generated_sql || "(No SQL included — available when Looker delivers json_detail.)";
      batchRowsMeta.textContent = "Showing " + rows.length + " of " + (batch.rows_inserted != null ? batch.rows_inserted : rows.length) + " inserted row(s)";
      renderRowsPreviewTable(rows);
      refreshBatches();
    } catch (err) {
      batchDetailWrap.classList.remove("hidden");
      batchMetaOutput.textContent = String(err);
    }
  }

  async function checkHealth() {
    try {
      const res = await callJsonEndpoint("/health", { method: "GET" });
      setBadge(healthBadge, res.ok ? "Health: OK (200)" : "Health: " + res.status, res.ok ? "ok" : "err");
      authOutputWrap.classList.remove("hidden");
      setBadge(authStatusBadge, "GET /health -> " + res.status, res.ok ? "ok" : "err");
      authLatency.textContent = res.elapsedMs + " ms";
      authOutput.textContent = res.body;
    } catch (err) {
      setBadge(healthBadge, "Health: error", "err");
      authOutputWrap.classList.remove("hidden");
      authOutput.textContent = String(err);
    }
  }

  async function listActions() {
    try {
      const res = await callJsonEndpoint("/", {
        method: "POST",
        headers: buildAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({}),
      });
      authOutputWrap.classList.remove("hidden");
      setBadge(authStatusBadge, "POST / -> " + res.status, res.ok ? "ok" : "err");
      authLatency.textContent = res.elapsedMs + " ms";
      authOutput.textContent = res.body;
    } catch (err) {
      authOutputWrap.classList.remove("hidden");
      setBadge(authStatusBadge, "Network error", "err");
      authOutput.textContent = String(err);
    }
  }

  async function fetchForm() {
    const actionName = actionSelect.value;
    const payload = {
      form_params: isBatchAction(actionName)
        ? buildBatchFormParams()
        : { category: categorySelect.value, notes: notesInput.value },
    };
    requestEndpointLabel.textContent = "POST /actions/" + actionName + "/form";
    requestPreview.textContent = JSON.stringify(payload, null, 2);
    try {
      const res = await callJsonEndpoint("/actions/" + encodeURIComponent(actionName) + "/form", {
        method: "POST",
        headers: buildAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify(payload),
      });
      setBadge(responseStatusBadge, "HTTP " + res.status, res.ok ? "ok" : "err");
      responseLatency.textContent = res.elapsedMs + " ms";
      responseOutput.textContent = res.body;
    } catch (err) {
      setBadge(responseStatusBadge, "Network error", "err");
      responseOutput.textContent = String(err);
    }
  }

  async function executeAction() {
    const actionName = actionSelect.value;
    const payload = buildExecutePayload();
    requestEndpointLabel.textContent = "POST /actions/" + actionName + "/execute";
    requestPreview.textContent = JSON.stringify(payload, null, 2);
    try {
      const res = await callJsonEndpoint("/actions/" + encodeURIComponent(actionName) + "/execute", {
        method: "POST",
        headers: buildAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify(payload),
      });
      setBadge(responseStatusBadge, "HTTP " + res.status, res.ok ? "ok" : "err");
      responseLatency.textContent = res.elapsedMs + " ms";
      responseOutput.textContent = res.body;
      if (res.ok && isBatchAction(actionName) && tokenInput.value) {
        refreshBatches();
      }
    } catch (err) {
      setBadge(responseStatusBadge, "Network error", "err");
      responseOutput.textContent = String(err);
    }
  }

  async function loadOpenApiSpec() {
    try {
      const res = await fetch("/openapi.json", { method: "GET" });
      if (!res.ok) {
        return;
      }
      const spec = await res.json();
      setBadge(specVersionBadge, "OpenAPI " + (spec.openapi || "3.0"), "info");
      const items = [];
      const paths = spec.paths || {};
      Object.keys(paths).forEach(function (path) {
        const methods = paths[path] || {};
        Object.keys(methods).forEach(function (method) {
          const op = methods[method] || {};
          const item = document.createElement("div");
          item.className = "endpoint-item";

          const head = document.createElement("div");
          head.className = "endpoint-head";

          const methodTag = document.createElement("span");
          methodTag.className = "method-tag";
          methodTag.textContent = method.toUpperCase();

          const pathEl = document.createElement("span");
          pathEl.className = "endpoint-path";
          pathEl.textContent = path;

          const authBadge = document.createElement("span");
          const requiresAuth = Array.isArray(op.security) && op.security.length > 0;
          setBadge(authBadge, requiresAuth ? "Token required" : "Public", requiresAuth ? "info" : "ok");

          head.appendChild(methodTag);
          head.appendChild(pathEl);
          head.appendChild(authBadge);
          item.appendChild(head);

          if (op.summary || op.description) {
            const desc = document.createElement("p");
            desc.className = "endpoint-desc";
            desc.textContent = op.summary || op.description;
            item.appendChild(desc);
          }

          items.push(item);
        });
      });
      endpointsContainer.replaceChildren.apply(endpointsContainer, items);
    } catch (_err) {
      // Ignore OpenAPI load failures gracefully.
    }
  }

  toggleTokenBtn.addEventListener("click", function () {
    const showing = tokenInput.type === "text";
    tokenInput.type = showing ? "password" : "text";
    toggleTokenBtn.textContent = showing ? "Show" : "Hide";
  });

  sampleQueryBtn.addEventListener("click", function () {
    sqlInput.value = SAMPLE_SQL;
    updateModeAndPreview();
  });

  sampleBatchBtn.addEventListener("click", function () {
    batchAttachmentInput.value = getSampleForFormat(batchFormatSelect.value);
    updateModeAndPreview();
  });

  batchFormatSelect.addEventListener("change", function () {
    batchAttachmentInput.value = getSampleForFormat(batchFormatSelect.value);
    updateModeAndPreview();
  });

  autoRefreshToggle.addEventListener("change", function () {
    if (autoRefreshTimer !== null) {
      clearInterval(autoRefreshTimer);
      autoRefreshTimer = null;
    }
    if (autoRefreshToggle.checked) {
      refreshBatches();
      autoRefreshTimer = setInterval(refreshBatches, 5000);
    }
  });

  [
    actionSelect,
    projectIdInput,
    datasetIdInput,
    tableIdInput,
    userIdInput,
    batchProjectInput,
    batchDatasetInput,
    batchesTableInput,
    rowsTableInput,
    actorEmailInput,
    actorIdInput,
    batchAttachmentInput,
    downloadUrlInput,
    sqlInput,
    cellValueInput,
    actionTypeSelect,
    prioritySelect,
    assigneeInput,
    campaignNameInput,
    channelSelect,
    approvalStatusSelect,
    snapshotLabelInput,
    batchNotesInput,
    categorySelect,
    notesInput,
  ].forEach(function (el) {
    el.addEventListener("input", updateModeAndPreview);
    el.addEventListener("change", updateModeAndPreview);
  });

  checkHealthBtn.addEventListener("click", checkHealth);
  listActionsBtn.addEventListener("click", listActions);
  refreshBatchesBtn.addEventListener("click", refreshBatches);
  fetchFormBtn.addEventListener("click", fetchForm);
  executeActionBtn.addEventListener("click", executeAction);

  sqlInput.value = SAMPLE_SQL;
  batchAttachmentInput.value = SAMPLE_JSON_DETAIL;
  updateModeAndPreview();
  checkHealth();
  loadOpenApiSpec();
})();

(() => {
  "use strict";

  const pageSize = 25;
  const endpoint = "/api/database/tables";
  const integer = new Intl.NumberFormat("en");
  const rowsPath = (key, offset) => endpoint + "/" + encodeURIComponent(key) + "?limit=" + pageSize + "&offset=" + offset;

  const descriptions = {
    tickets: "The Kafka writer inserts one row per original submission. Use its id to find model output and any employee review.",
    ticket_predictions: "The router consumes the full ticket from Kafka and saves the outcome, score and version here. Its ticket_id matches the ID FastAPI published. This row can arrive before the original.",
    ticket_reviews: "An employee’s accepted or corrected intent and team appear here after review. The original prediction remains available alongside the review in the joined view.",
    ticket_routes: "The live view joins submissions to predictions and reviews by ticket ID. A LEFT JOIN keeps every saved ticket visible. An original without a prediction shows queued and NULL prediction fields. A prediction that arrives first appears in ticket_predictions until the writer saves the original.",
    ticket_routing_facts: "dbt builds one row per saved ticket, with predicted and assigned teams, review agreement and routing time. Airflow refreshes this table every five minutes.",
    hourly_queue_performance: "dbt groups the ticket facts by arrival hour and predicted team. Airflow refreshes both analytics tables every five minutes."
  };

  function makeButton(label, purpose, command, onClick, primary = false) {
    const button = action(label, primary ? "primary" : "secondary", onClick);
    const wrap = window.dispatchControls.commandCaption(button, purpose, command);
    return {button, wrap, code: wrap.querySelector("code")};
  }
  function absoluteTime(value) {
    const date = new Date(value);
    return value && Number.isFinite(date.getTime()) ? date.toISOString().replace("T", " ").replace("Z", " UTC") : "Unknown";
  }
  function buildTable(columns, rows, name) {
    const scroll = node("div", "db-scroll");
    scroll.tabIndex = 0;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", name + " rows. Scroll horizontally to see every column.");
    const table = node("table", "db-table");
    table.setAttribute("aria-label", name);
    const header = table.createTHead().insertRow();
    for (const column of columns) {
      const th = node("th");
      th.scope = "col";
      th.append(node("span", "", column.name), node("small", "", column.type));
      header.append(th);
    }
    const body = table.createTBody();
    for (const row of rows) {
      const tr = body.insertRow();
      for (const {name: key, type} of columns) {
        const cell = tr.insertCell();
        const value = row[key];
        if (value === null) {
          cell.append(node("span", "db-null", "NULL"));
        } else if (typeof value === "object") {
          cell.append(node("code", "db-json", JSON.stringify(value)));
        } else {
          cell.textContent = String(value);
          if (type.includes("timestamp") || type === "uuid") cell.className = "db-literal";
          if (key === "text") cell.className = "db-message";
        }
      }
    }
    scroll.append(table);
    return scroll;
  }

  window.showDatabase = host => {
    let request = 0, tables = [], offset = 0;
    const workspace = node("div", "db-workspace");
    const tools = node("section", "card db-toolbar");
    const field = node("label", "db-picker", "PostgreSQL table or view");
    const select = node("select");
    select.add(new Option("Loading tables…", ""));
    select.disabled = true;
    field.append(select);
    const refresh = makeButton("Refresh view", "Read the latest rows from PostgreSQL.", "GET " + endpoint,
      () => select.value ? loadPage(offset) : loadCatalog(), true);
    refresh.button.disabled = true;
    const query = node("details", "db-query");
    const queryTitle = node("summary", "", "SQL for this page");
    query.append(queryTitle);
    const sql = node("pre", "db-sql");
    query.append(sql);
    query.hidden = true;
    const description = node("p", "db-description");
    tools.append(field, refresh.wrap, description, query);

    const result = node("section", "card db-results");
    const heading = node("header", "db-result-head");
    const title = node("h2", "", "Table rows");
    const count = node("span", "db-count");
    const stamp = node("p", "db-snapshot");
    const line = node("div", "db-result-title");
    line.append(title, count);
    heading.append(line, stamp);
    const content = node("div", "db-content");
    const state = node("p", "db-message-state", "Loading table list…");
    state.setAttribute("role", "status");
    const footer = node("div", "db-pager");
    const previous = makeButton("Previous", "Read the preceding page.", "", () => loadPage(Math.max(0, offset - pageSize)));
    const next = makeButton("Next", "Read the following page.", "", () => loadPage(offset + pageSize));
    footer.append(previous.wrap, next.wrap);
    footer.hidden = true;
    result.append(heading, state, content, footer);
    workspace.append(tools, result);
    host.replaceChildren(workspace);
    const isCurrent = token => token === request && workspace.isConnected;

    function clearView(message) {
      content.replaceChildren();
      state.className = "db-message-state";
      state.hidden = false;
      state.textContent = message;
      count.textContent = stamp.textContent = "";
      query.hidden = footer.hidden = true;
    }
    function showError(error) {
      state.className = "db-message-state error";
      state.textContent = error.message;
      state.hidden = false;
      refresh.button.disabled = false;
    }
    async function loadCatalog() {
      const token = ++request;
      refresh.button.disabled = true;
      clearView("Loading table list…");
      try {
        const data = await api(endpoint);
        if (!isCurrent(token)) return;
        tables = data.tables;
        if (!tables.length) {
          select.replaceChildren(new Option("No tables", ""));
          state.textContent = "No project tables are available.";
          refresh.button.disabled = false;
          return;
        }
        select.replaceChildren(...tables.map(t => new Option(t.name + (t.available ? "" : " (unavailable)"), t.key)));
        const requested = new URLSearchParams(location.search).get("table") || "ticket_routes";
        if (tables.some(t => t.key === requested)) select.value = requested;
        select.disabled = false;
        await loadPage(0);
      } catch (error) { if (isCurrent(token)) showError(error); }
    }
    async function loadPage(start) {
      const key = select.value;
      const token = ++request;
      offset = start;
      const route = rowsPath(key, start);
      description.textContent = descriptions[key] || "";
      queryTitle.textContent = key === "ticket_routes" ? "Executed SQL · live LEFT JOIN" : "Executed SQL";
      refresh.button.textContent = key === "ticket_routes" ? "Run join" : "Refresh view";
      refresh.wrap.querySelector(".control-caption").textContent = key === "ticket_routes" ?
        "Join live submissions, predictions and reviews in PostgreSQL." : "Read the latest rows from PostgreSQL.";
      refresh.code.textContent = "GET " + route;
      refresh.button.disabled = true;
      title.textContent = tables.find(t => t.key === key)?.name || key;
      clearView("Reading rows…");
      try {
        const data = await api(route);
        if (!isCurrent(token)) return;
        const lastOffset = Math.max(0, Math.ceil(data.total / pageSize) - 1) * pageSize;
        if (start > lastOffset) { await loadPage(lastOffset); return; }
        select.selectedOptions[0].textContent = data.name;
        count.textContent = integer.format(data.total) + (data.total === 1 ? " row" : " rows") + " · " + data.columns.length + " columns";
        stamp.textContent = "Database snapshot · " + absoluteTime(data.checked_at);
        sql.textContent = data.sql;
        query.open = key === "ticket_routes";
        query.hidden = false;
        content.replaceChildren(buildTable(data.columns, data.rows, data.name));
        if (data.rows.length) {
          state.textContent = "Rows " + integer.format(start + 1) + "–" + integer.format(start + data.rows.length) +
            " of " + integer.format(data.total) + ". Scroll across to inspect every column.";
        } else {
          state.textContent = "This table has no rows yet.";
        }
        footer.hidden = data.total <= pageSize;
        previous.button.disabled = start === 0;
        next.button.disabled = !data.has_more;
        previous.code.textContent = "GET " + rowsPath(key, Math.max(0, start - pageSize));
        next.code.textContent = "GET " + rowsPath(key, start + pageSize);
      } catch (error) {
        if (isCurrent(token)) showError(error);
      } finally {
        if (isCurrent(token)) refresh.button.disabled = false;
      }
    }
    select.addEventListener("change", () => {
      const url = new URL(location.href);
      url.searchParams.set("table", select.value);
      history.replaceState(null, "", url);
      loadPage(0);
    });
    loadCatalog();
  };
})();

"use strict";

const byId = (id) => document.getElementById(id);
const active = (job) => job && (job.status === "queued" || job.status === "running");
const title = (status) => status ? status[0].toUpperCase() + status.slice(1) : "";
const number = new Intl.NumberFormat();
const dates = new Intl.DateTimeFormat(undefined, { dateStyle: "short", timeStyle: "medium" });
const storageKey = "slot-relay-recent-jobs";
const tokenKey = "slot-relay-cancellation-tokens";
const jobs = new Map();
let recent = readRecent();
const tokens = readTokens();
let cancellationTokenRequired = null;
let selected = null;
let selectionVersion = 0;
let polling = false;
let cancelling = false;
let jobError = false;
let jobMissing = false;
let loadSequence = 0;

function parseID(value) {
  const match = /^#?([1-9]\d{0,18})$/.exec((value || "").trim());
  return match && BigInt(match[1]) <= 9223372036854775807n ? match[1] : null;
}

function readRecent() {
  try {
    const values = JSON.parse(localStorage.getItem(storageKey) || "[]");
    return [...new Set(values.filter((id) => typeof id === "string" && parseID(id) === id))].slice(0, 12);
  } catch {
    return [];
  }
}

function readTokens() {
  try {
    const values = JSON.parse(localStorage.getItem(tokenKey) || "{}");
    return new Map(recent.filter((id) => typeof values[id] === "string").map((id) => [id, values[id]]));
  } catch {
    return new Map();
  }
}

function remember(id, token) {
  recent = [id, ...recent.filter((item) => item !== id)].slice(0, 12);
  if (token) tokens.set(id, token);
  for (const saved of tokens.keys()) {
    if (!recent.includes(saved)) tokens.delete(saved);
  }
  try {
    localStorage.setItem(storageKey, JSON.stringify(recent));
    localStorage.setItem(tokenKey, JSON.stringify(Object.fromEntries(tokens)));
  } catch {
    // The current session can still keep a recent list.
  }
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function badge(status) {
  const chip = element("span", title(status), "badge");
  if (status) chip.classList.add(status);
  return chip;
}

function message(id, text, error = false) {
  const node = byId(id);
  const value = text || "";
  if (node.textContent !== value) node.textContent = value;
  node.classList.toggle("error", error);
  node.hidden = !value;
}

async function request(path, options) {
  const response = await fetch(path, { cache: "no-store", signal: AbortSignal.timeout(8000), ...options });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const error = new Error(body.error || "The API is unavailable. Try again.");
    error.status = response.status;
    throw error;
  }
  return response.json();
}

function renderRecent() {
  const list = byId("recent-list");
  const existing = new Map(Array.from(list.children, (row) => [row.dataset.id, row]));
  for (const id of recent) {
    let row = existing.get(id);
    if (!row) {
      row = element("li");
      row.dataset.id = id;
      const link = element("a");
      link.href = "?job=" + id;
      link.append(element("strong", "#" + id, "mono"), badge(null));
      row.append(link);
    }
    existing.delete(id);
    const link = row.firstElementChild;
    if (id === selected) link.setAttribute("aria-current", "true");
    else link.removeAttribute("aria-current");
    const status = jobs.get(id)?.status;
    if (link.lastElementChild.textContent !== title(status)) {
      link.lastElementChild.replaceWith(badge(status));
    }
    const position = recent.indexOf(id);
    if (list.children[position] !== row) list.insertBefore(row, list.children[position] || null);
  }
  for (const row of existing.values()) row.remove();
  byId("recent-empty").hidden = recent.length > 0;
}

function duration(start, end) {
  return start && end ? number.format(Math.max(0, Date.parse(end) - Date.parse(start))) + " ms" : "—";
}

function displayDate(value) {
  if (!value) return "—";
  const time = element("time", dates.format(new Date(value)));
  time.dateTime = value;
  return time;
}

function subsection(heading) {
  const section = element("section", undefined, "subsection");
  section.append(element("h3", heading));
  return section;
}

function metrics(job) {
  const list = element("dl", undefined, "metrics");
  const latest = job.attempts.at(-1);
  const data = [
    ["First queue wait", duration(job.created_at, job.attempts[0]?.started_at)],
    ["Latest attempt", duration(latest?.started_at, latest?.finished_at)],
    ["Simulated usage", job.usage ? number.format(job.usage.elapsed_ms) + " ms" : "—"],
  ];
  for (const [label, value] of data) {
    const cell = element("div");
    cell.append(element("dt", label), element("dd", value, "numeral"));
    list.append(cell);
  }
  return list;
}

function resultSection(result) {
  const section = subsection("Result");
  section.append(element("p", number.format(result.row_count) + " rows · Total " + number.format(result.total)));
  const chart = element("ul", undefined, "chart numeral");
  const categories = result.top_categories || [];
  const max = Math.max(1, ...categories.map((item) => item.total));
  for (const category of categories) {
    const row = element("li");
    const track = element("span", undefined, "bar");
    track.setAttribute("aria-hidden", "true");
    const fill = element("span");
    fill.style.width = Math.max(0, category.total / max * 100) + "%";
    track.append(fill);
    row.append(element("span", category.category), track, element("strong", number.format(category.total)));
    chart.append(row);
  }
  section.append(chart);
  return section;
}

function tableRow(values, labels) {
  const row = element("tr");
  row.setAttribute("role", "row");
  for (const [index, value] of values.entries()) {
    const cell = element("td");
    cell.setAttribute("role", "cell");
    cell.dataset.label = labels[index];
    cell.append(value);
    row.append(cell);
  }
  return row;
}

function attemptsSection(attempts) {
  const section = subsection("Attempt history");
  if (!attempts.length) {
    section.append(element("p", "No attempts yet.", "muted"));
    return section;
  }

  const scroll = element("div", undefined, "table-scroll");
  const table = element("table");
  table.setAttribute("role", "table");
  const head = table.createTHead().insertRow();
  const labels = ["Attempt", "Worker", "Started", "Finished", "Outcome"];
  for (const label of labels) {
    const header = element("th", label);
    header.scope = "col";
    head.append(header);
  }
  const body = table.createTBody();
  for (const [index, attempt] of attempts.entries()) {
    body.append(tableRow([
      String(index + 1), element("span", attempt.worker_id, "mono"),
      displayDate(attempt.started_at), displayDate(attempt.finished_at),
      attempt.error || (attempt.finished_at ? "Completed" : "In progress"),
    ], labels));
  }
  scroll.append(table);
  section.append(scroll);
  return section;
}

function renderJob() {
  const job = jobs.get(selected);
  byId("job-title").textContent = selected ? "Job #" + selected : "Job details";
  const status = byId("job-status");
  if (status.textContent !== title(job?.status)) {
    status.replaceChildren(...(job ? [badge(job.status)] : []));
  }
  byId("copy").hidden = !job;
  const cancel = byId("cancel");
  const canCancel = active(job) && (cancellationTokenRequired === false || tokens.has(selected));
  const hidFocusedCancel = document.activeElement === cancel && !canCancel;
  cancel.hidden = !canCancel;
  cancel.disabled = cancelling;
  if (hidFocusedCancel) byId("job-title").focus();
  const empty = byId("job-empty");
  empty.hidden = Boolean(job);
  empty.textContent = selected ? "Waiting for job details…" : "Run a CSV analysis or open a job by ID.";

  const data = byId("job-data");
  data.hidden = !job;
  if (!job) {
    data.replaceChildren();
    return;
  }
  data.replaceChildren(metrics(job));
  if (job.result) data.append(resultSection(job.result));
  if (job.error) data.append(element("p", job.error, "message error"));
  if (job.status === "cancelled") data.append(element("p", "This job was cancelled.", "muted"));
  data.append(attemptsSection(job.attempts));
}

async function loadJob(id, version) {
  const sequence = ++loadSequence;
  try {
    const job = await request("/jobs/" + id);
    if (selected !== id || selectionVersion !== version || sequence !== loadSequence) return;
    const changed = JSON.stringify(jobs.get(id)) !== JSON.stringify(job);
    jobs.set(id, job);
    if (changed) {
      renderJob();
      renderRecent();
    }
    byId("job-empty").hidden = true;
    if (jobError) message("job-message");
    jobError = false;
  } catch (error) {
    if (selected !== id || selectionVersion !== version || sequence !== loadSequence) return;
    jobError = true;
    byId("job-empty").hidden = true;
    message("job-message", error.status === 404 ? "No job found with ID #" + id + "." : "Could not load this job. Retrying…", true);
    if (error.status === 404) {
      jobMissing = true;
      jobs.delete(id);
      renderJob();
      byId("job-empty").hidden = true;
    }
  }
}

function selectJob(id, navigate = false, focus = false) {
  selected = id;
  selectionVersion += 1;
  jobError = false;
  jobMissing = false;
  message("job-message");
  byId("job-id").value = id || "";
  if (navigate) {
    const url = new URL(location.href);
    if (id) url.searchParams.set("job", id);
    else url.searchParams.delete("job");
    if (url.href !== location.href) history.pushState(null, "", url);
  }
  renderRecent();
  renderJob();
  if (focus) byId("job-title").focus();
  if (id) void loadJob(id, selectionVersion);
}

function selectFromURL() {
  const url = new URL(location.href);
  const value = url.searchParams.get("job");
  selectJob(parseID(value));
  if (value !== null && !selected) message("job-message", "Enter a valid job ID.", true);
}

async function refreshWorkers() {
  const online = byId("online");
  try {
    const workers = await request("/workers");
    const count = workers.filter((worker) => worker.status !== "offline").length;
    online.classList.toggle("online", count > 0);
    const summary = count + (count === 1 ? " worker online" : " workers online");
    if (online.textContent !== summary) online.textContent = summary;
    message("worker-message", workers.length ? "" : "No workers registered.");
    byId("worker-table").hidden = !workers.length;
    byId("worker-rows").replaceChildren(...workers.map((worker) => tableRow([
      element("span", worker.id, "mono"), badge(worker.status),
      String(worker.slots), displayDate(worker.last_heartbeat_at),
    ], ["Instance ID", "Status", "Slots", "Last heartbeat"])));
  } catch {
    online.textContent = "Worker status unavailable";
    online.classList.remove("online");
    message("worker-message", "Could not refresh workers. Retrying…", true);
  }
}

async function refresh() {
  if (polling) return;
  polling = true;
  try {
    const tasks = [refreshWorkers()];
    if (cancellationTokenRequired === null) {
      tasks.push(request("/demo-config").then((config) => {
        cancellationTokenRequired = config.cancellation_token_required;
        renderJob();
      }).catch(() => {}));
    }
    if (selected && !cancelling && !jobMissing && (!jobs.has(selected) || active(jobs.get(selected)) || jobError)) {
      tasks.push(loadJob(selected, selectionVersion));
    }
    for (const id of recent) {
      if (id === selected || (jobs.has(id) && !active(jobs.get(id)))) continue;
      tasks.push(request("/jobs/" + id).then((job) => {
        if (id !== selected) jobs.set(id, job);
      }).catch(() => {}));
    }
    await Promise.all(tasks);
    renderRecent();
  } finally {
    polling = false;
  }
}

byId("open-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const input = byId("job-id");
  const id = parseID(input.value);
  if (!id) {
    input.setCustomValidity("Enter a positive numeric job ID.");
    input.reportValidity();
    return;
  }
  selectJob(id, true, true);
});
byId("job-id").addEventListener("input", (event) => event.target.setCustomValidity(""));
byId("recent-list").addEventListener("click", (event) => {
  const link = event.target.closest("a");
  if (!link || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  selectJob(link.closest("li").dataset.id, true, true);
});

byId("submit").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  message("submit-message", "Submitting…");
  try {
    const job = await request("/jobs", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ kind: "analyze_dataset" }),
    });
    const id = String(job.id);
    jobs.set(id, job);
    remember(id, job.cancellation_token);
    delete job.cancellation_token;
    message("submit-message");
    selectJob(id, true, true);
  } catch (error) {
    const text = error.status === 429
      ? (error.message === "job queue is full" ? "The queue is full. Wait for a job to finish and try again." : error.message)
      : "Could not confirm submission. Check your connection before trying again.";
    message("submit-message", text, true);
  } finally {
    button.disabled = false;
  }
});

byId("cancel").addEventListener("click", async () => {
  const id = selected;
  if (!active(jobs.get(id)) || cancelling) return;
  cancelling = true;
  const version = ++selectionVersion;
  byId("cancel").disabled = true;
  message("job-message", "Cancelling…");
  try {
    const token = tokens.get(id);
    const headers = token ? { "X-Job-Cancellation-Token": token } : {};
    await request("/jobs/" + id + "/cancel", { method: "POST", headers });
    if (version === selectionVersion) message("job-message", "Cancellation accepted.");
  } catch (error) {
    if (version === selectionVersion) {
      message("job-message", error.status === 409 ? "This job finished before cancellation." : "Could not confirm cancellation.", true);
    }
  } finally {
    cancelling = false;
    byId("cancel").disabled = false;
    if (version === selectionVersion) await loadJob(id, version);
  }
});

byId("copy").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(location.href);
    message("job-message", "Link copied.");
  } catch {
    message("job-message", "Copy this job’s link from the browser address bar.");
  }
});

window.addEventListener("popstate", selectFromURL);
selectFromURL();
void refresh();
setInterval(refresh, 2500);

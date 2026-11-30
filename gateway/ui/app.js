const API = "/api/v1";
const REFRESH_INTERVAL_MS = 3000;
const TOKEN_STORAGE_KEY = "eventstream.accessToken";

class ApiFailure extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

const session = {
  token: sessionStorage.getItem(TOKEN_STORAGE_KEY),
  remember(token) {
    this.token = token;
    sessionStorage.setItem(TOKEN_STORAGE_KEY, token);
  },
  forget() {
    this.token = null;
    sessionStorage.removeItem(TOKEN_STORAGE_KEY);
  },
};

async function request(path, { method = "GET", body } = {}) {
  const response = await fetch(API + path, {
    method,
    headers: {
      Authorization: `Bearer ${session.token ?? ""}`,
      ...(body === undefined ? {} : { "Content-Type": "application/json" }),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (response.ok) {
    return response;
  }
  const failure = await response.json().catch(() => null);
  throw new ApiFailure(
    response.status,
    failure?.error?.code ?? "Error",
    failure?.error?.message ?? `The gateway answered ${response.status}`,
  );
}

async function fetchJson(path, options) {
  const response = await request(path, options);
  return response.status === 204 ? null : response.json();
}

/* ---------- Building the page ---------- */

function element(tag, properties = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(properties)) {
    if (value === undefined || value === null || value === false) continue;
    if (name === "text") node.textContent = value;
    else if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else if (name in node && name !== "list") node[name] = value;
    else node.setAttribute(name, value === true ? "" : value);
  }
  node.append(...children.filter((child) => child !== null && child !== undefined));
  return node;
}

function replaceContent(node, ...children) {
  node.replaceChildren(...children.filter((child) => child !== null && child !== undefined));
}

function dataTable(columns, rows, { onSelect, isSelected } = {}) {
  const head = element("tr", {}, ...columns.map((column) =>
    element("th", { text: column.title, className: column.numeric ? "number" : "", scope: "col" })));
  const body = rows.map((row) => {
    const cells = columns.map((column) => {
      const content = column.value(row);
      const className = [column.numeric ? "number" : "", column.wrap ? "wrap" : ""].join(" ").trim();
      return content instanceof Node
        ? element("td", { className }, content)
        : element("td", { className, text: content ?? "–" });
    });
    if (!onSelect) return element("tr", {}, ...cells);
    return element("tr", {
      className: "selectable",
      tabIndex: 0,
      "aria-selected": isSelected?.(row) ? "true" : "false",
      onclick: () => onSelect(row),
      onkeydown: (event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          onSelect(row);
        }
      },
    }, ...cells);
  });
  const emptyRow = element("tr", {}, element("td", { colSpan: columns.length, className: "muted", text: "Nothing here yet." }));
  return element("div", { className: "table-scroll" },
    element("table", {}, element("thead", {}, head), element("tbody", {}, ...(body.length ? body : [emptyRow]))));
}

function pill(text, status) {
  return element("span", { className: "pill", "data-status": status, text });
}

function labelled(labelText, control) {
  return element("label", {}, labelText, control);
}

function statCard(label, number, status) {
  return element("div", { className: "card", "data-status": status },
    element("div", { className: "label", text: label }),
    element("div", { className: "number", text: number }));
}

const noticeElement = document.getElementById("notice");
let noticeTimer;

function notify(message, kind = "error") {
  clearTimeout(noticeTimer);
  noticeElement.textContent = message;
  noticeElement.dataset.kind = kind;
  noticeElement.hidden = false;
  if (kind === "success") {
    noticeTimer = setTimeout(() => { noticeElement.hidden = true; }, 5000);
  }
}

function clearNotice() {
  noticeElement.hidden = true;
}

/** Runs an action the operator asked for and reports how it went. */
async function perform(action, successMessage) {
  clearNotice();
  try {
    const result = await action();
    if (successMessage) notify(successMessage, "success");
    return result;
  } catch (failure) {
    notify(failure.message);
    return undefined;
  }
}

/* ---------- Showing values ---------- */

const wholeNumber = new Intl.NumberFormat();
const oneDecimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });

function formatCount(count) {
  return count === null || count === undefined ? "–" : wholeNumber.format(count);
}

function formatBytes(bytes) {
  if (bytes === null || bytes === undefined) return "–";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let amount = bytes;
  let unit = 0;
  while (amount >= 1024 && unit < units.length - 1) {
    amount /= 1024;
    unit += 1;
  }
  return `${oneDecimal.format(amount)} ${units[unit]}`;
}

function formatClock(timestampMs) {
  return new Date(timestampMs).toLocaleTimeString();
}

function formatDateTime(timestampMs) {
  return new Date(timestampMs).toLocaleString();
}

function brokerList(brokerIds) {
  return brokerIds.length ? brokerIds.join(", ") : "none";
}

/* ---------- Charts ---------- */

const SVG_NAMESPACE = "http://www.w3.org/2000/svg";
const CHART = { width: 600, height: 150, top: 8, bottom: 6 };

function svgElement(tag, attributes) {
  const node = document.createElementNS(SVG_NAMESPACE, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  return node;
}

/** A line chart of one or more series over the same samples. */
function lineChart(title, samples, series, formatValue) {
  const peak = Math.max(1e-9, ...series.flatMap((line) => samples.map(line.value)));
  const drawableHeight = CHART.height - CHART.top - CHART.bottom;
  const xOf = (index) => (samples.length < 2 ? 0 : (index / (samples.length - 1)) * CHART.width);
  const yOf = (value) => CHART.top + drawableHeight * (1 - value / peak);

  const latestValues = series.map((line) => {
    const latest = samples.length ? line.value(samples[samples.length - 1]) : 0;
    return `${line.label} ${formatValue(latest)}`;
  });
  const svg = svgElement("svg", {
    viewBox: `0 0 ${CHART.width} ${CHART.height}`,
    preserveAspectRatio: "none",
    role: "img",
    "aria-label": `${title}. Latest: ${latestValues.join(", ")}. Peak ${formatValue(peak)}.`,
  });
  svg.append(svgElement("line", { class: "axis", x1: 0, x2: CHART.width, y1: CHART.height - CHART.bottom, y2: CHART.height - CHART.bottom }));
  for (const line of series) {
    const points = samples.map((sample, index) => `${xOf(index).toFixed(1)},${yOf(line.value(sample)).toFixed(1)}`);
    svg.append(svgElement("polyline", {
      points: points.join(" "),
      fill: "none",
      stroke: line.color,
      "stroke-width": 2,
      "vector-effect": "non-scaling-stroke",
    }));
  }

  const legend = element("div", { className: "legend" },
    ...series.map((line, index) => element("span", {},
      element("span", { className: "swatch", style: `background:${line.color}` }), latestValues[index])),
    element("span", { text: `peak ${formatValue(peak)}` }),
    samples.length
      ? element("span", { text: `${formatClock(samples[0].timestamp)} – ${formatClock(samples[samples.length - 1].timestamp)}` })
      : element("span", { text: "collecting…" }));
  return element("figure", { className: "chart" }, element("figcaption", { text: title }), svg, legend);
}

const perSecond = (value) => `${oneDecimal.format(value)}/s`;
const bytesPerSecond = (value) => `${formatBytes(value)}/s`;
const COLOR_IN = "var(--chart-in)";
const COLOR_OUT = "var(--chart-out)";

function trafficCharts(samples) {
  return [
    lineChart("Records per second", samples, [
      { label: "in", color: COLOR_IN, value: (sample) => sample.records_in_per_second },
      { label: "out", color: COLOR_OUT, value: (sample) => sample.records_out_per_second },
    ], perSecond),
    lineChart("Bytes per second", samples, [
      { label: "in", color: COLOR_IN, value: (sample) => sample.bytes_in_per_second },
      { label: "out", color: COLOR_OUT, value: (sample) => sample.bytes_out_per_second },
    ], bytesPerSecond),
  ];
}

/* ---------- Views ---------- */

class OverviewView {
  mount(container) {
    this.cards = element("div", { className: "cards" });
    this.issues = element("div");
    this.charts = element("div", { className: "charts" });
    replaceContent(container, element("h2", { text: "Cluster health" }), this.cards, this.issues,
      element("h2", { text: "Traffic" }), this.charts);
  }

  async refresh() {
    const [health, history] = await Promise.all([fetchJson("/health"), fetchJson("/metrics/history")]);
    const latest = history.samples[history.samples.length - 1];
    replaceContent(this.cards,
      statCard("Status", health.status, health.status),
      statCard("Active controller", health.controller_id === null ? "none" : `broker ${health.controller_id}`,
        health.controller_id === null ? "unavailable" : undefined),
      statCard("Brokers alive", `${health.brokers_alive} / ${health.brokers_total}`,
        health.brokers_alive < health.brokers_total ? "degraded" : undefined),
      statCard("Topics", formatCount(health.topics)),
      statCard("Partitions", formatCount(health.partitions)),
      statCard("Under-replicated", formatCount(health.under_replicated_partitions),
        health.under_replicated_partitions ? "degraded" : undefined),
      statCard("Offline partitions", formatCount(health.offline_partitions),
        health.offline_partitions ? "unavailable" : undefined),
      statCard("Refusing safe writes", formatCount(health.partitions_below_min_in_sync),
        health.partitions_below_min_in_sync ? "unavailable" : undefined),
      statCard("Consumer lag", formatCount(latest?.total_consumer_lag)),
      statCard("Data size", formatBytes(latest?.stored_bytes)));
    replaceContent(this.issues, health.issues.length
      ? element("ul", { className: "issues" }, ...health.issues.map((issue) => element("li", { text: issue })))
      : element("p", { className: "muted", text: "No issues." }));
    replaceContent(this.charts, ...trafficCharts(history.samples));
  }
}

class TopicsView {
  mount(container) {
    this.selectedTopic = null;
    this.list = element("div");
    this.detail = element("section", { className: "panel", hidden: true, "aria-live": "polite" });
    replaceContent(container, element("h2", { text: "Topics" }), this.list,
      element("h3", { text: "Create a topic" }), this.creationForm(), this.detail);
  }

  creationForm() {
    const name = element("input", { required: true, pattern: "[A-Za-z0-9_\\-]+", placeholder: "orders" });
    const partitions = element("input", { type: "number", min: 1, placeholder: "default" });
    const replicationFactor = element("input", { type: "number", min: 1, placeholder: "default" });
    const minInSync = element("input", { type: "number", min: 1, placeholder: "default" });
    const optionalNumber = (input) => (input.value === "" ? undefined : Number(input.value));

    return element("form", {
      className: "form-row",
      onsubmit: async (event) => {
        event.preventDefault();
        const created = await perform(() => fetchJson("/topics", {
          method: "POST",
          body: {
            name: name.value,
            partition_count: optionalNumber(partitions),
            replication_factor: optionalNumber(replicationFactor),
            min_in_sync_replicas: optionalNumber(minInSync),
          },
        }), `Topic ${name.value} was created.`);
        if (created) {
          event.target.reset();
          await this.refresh();
        }
      },
    },
    labelled("Name", name), labelled("Partitions", partitions),
    labelled("Replication factor", replicationFactor), labelled("Min in-sync replicas", minInSync),
    element("button", { type: "submit", text: "Create topic" }));
  }

  async refresh() {
    this.topics = await fetchJson("/topics");
    const sumOf = (topic, field) => topic.partitions.reduce((sum, partition) => sum + (partition[field] ?? 0), 0);
    replaceContent(this.list, dataTable([
      { title: "Topic", value: (topic) => topic.name },
      { title: "Partitions", numeric: true, value: (topic) => formatCount(topic.partition_count) },
      { title: "Replication", numeric: true, value: (topic) => formatCount(topic.replication_factor) },
      { title: "Min in-sync", numeric: true, value: (topic) => formatCount(topic.min_in_sync_replicas) },
      { title: "Records", numeric: true, value: (topic) => formatCount(sumOf(topic, "high_watermark")) },
      { title: "Size", numeric: true, value: (topic) => formatBytes(sumOf(topic, "size_bytes")) },
      { title: "State", value: (topic) => this.stateOf(topic) },
    ], this.topics, {
      onSelect: (topic) => this.select(topic.name),
      isSelected: (topic) => topic.name === this.selectedTopic,
    }));
    this.showPartitions();
  }

  stateOf(topic) {
    const lacksInSyncReplicas = (partition) => partition.in_sync_replicas.length < topic.min_in_sync_replicas;
    if (topic.partitions.some((partition) => partition.leader === null)) return pill("offline partitions", "unavailable");
    if (topic.partitions.some(lacksInSyncReplicas)) return pill("refusing safe writes", "unavailable");
    if (topic.partitions.some((partition) => partition.is_under_replicated)) return pill("under-replicated", "degraded");
    return pill("healthy", "healthy");
  }

  selected() {
    return this.topics?.find((topic) => topic.name === this.selectedTopic);
  }

  select(topicName) {
    this.selectedTopic = topicName;
    const topic = this.selected();
    this.partitions = element("div");
    this.records = element("div");
    replaceContent(this.detail,
      element("h2", { text: `Topic ${topic.name}` }),
      element("h3", { text: "Settings" }), this.settingsForm(topic),
      element("h3", { text: "Partitions" }), this.partitions,
      element("h3", { text: "Produce a record" }), this.produceForm(topic),
      element("h3", { text: "Browse records" }), this.browseForm(topic), this.records);
    this.detail.hidden = false;
    this.refresh();
  }

  showPartitions() {
    const topic = this.selected();
    if (!topic) return;
    replaceContent(this.partitions, dataTable([
      { title: "Partition", numeric: true, value: (partition) => String(partition.id) },
      { title: "Leader", value: (partition) => (partition.leader === null ? pill("none", "unavailable") : `broker ${partition.leader}`) },
      { title: "Epoch", numeric: true, value: (partition) => String(partition.leader_epoch) },
      { title: "Replicas", value: (partition) => brokerList(partition.replicas) },
      { title: "In sync", value: (partition) => (partition.is_under_replicated
        ? pill(brokerList(partition.in_sync_replicas), "degraded") : brokerList(partition.in_sync_replicas)) },
      { title: "Committed up to", numeric: true, value: (partition) => formatCount(partition.high_watermark) },
      { title: "Log end", numeric: true, value: (partition) => formatCount(partition.log_end_offset) },
      { title: "Size", numeric: true, value: (partition) => formatBytes(partition.size_bytes) },
    ], topic.partitions));
  }

  settingsForm(topic) {
    const minInSync = element("input", { type: "number", min: 1, max: topic.replication_factor, value: topic.min_in_sync_replicas });
    const segmentBytes = element("input", { type: "number", min: 1, value: topic.segment_max_bytes });
    const uncleanElection = element("input", { type: "checkbox", checked: topic.unclean_leader_election });
    return element("form", {
      className: "form-row",
      onsubmit: async (event) => {
        event.preventDefault();
        await perform(() => fetchJson(`/topics/${topic.name}`, {
          method: "PATCH",
          body: {
            min_in_sync_replicas: Number(minInSync.value),
            segment_max_bytes: Number(segmentBytes.value),
            unclean_leader_election: uncleanElection.checked,
          },
        }), `Settings of ${topic.name} were changed and are in effect.`);
        await this.refresh();
      },
    },
    labelled("Min in-sync replicas", minInSync),
    labelled("Segment size (bytes)", segmentBytes),
    element("label", { className: "check" }, uncleanElection,
      "Allow unclean leader election (stay available, may lose records)"),
    element("button", { type: "submit", text: "Save settings" }));
  }

  produceForm(topic) {
    const key = element("input", { placeholder: "optional" });
    const value = element("input", { required: true, size: 40 });
    return element("form", {
      className: "form-row",
      onsubmit: async (event) => {
        event.preventDefault();
        const record = { value: value.value, ...(key.value ? { key: key.value } : {}) };
        const produced = await perform(() => fetchJson(`/topics/${topic.name}/records`, { method: "POST", body: { records: [record] } }));
        if (produced) {
          const stored = produced.records[0];
          notify(`Stored in partition ${stored.partition} at offset ${stored.offset}.`, "success");
          value.value = "";
          await this.refresh();
        }
      },
    }, labelled("Key", key), labelled("Value", value), element("button", { type: "submit", text: "Produce" }));
  }

  browseForm(topic) {
    const partition = element("select", {}, ...topic.partitions.map((each) => element("option", { value: each.id, text: String(each.id) })));
    const offset = element("input", { type: "number", min: 0, value: 0 });
    const maxRecords = element("input", { type: "number", min: 1, max: 1000, value: 50 });
    return element("form", {
      className: "form-row",
      onsubmit: async (event) => {
        event.preventDefault();
        const path = `/topics/${topic.name}/partitions/${partition.value}/records?offset=${offset.value}&max_records=${maxRecords.value}`;
        const fetched = await perform(() => fetchJson(path));
        if (!fetched) return;
        replaceContent(this.records, dataTable([
          { title: "Offset", numeric: true, value: (record) => String(record.offset) },
          { title: "Time", value: (record) => formatDateTime(record.timestamp) },
          { title: "Key", wrap: true, value: (record) => record.key },
          { title: "Value", wrap: true, value: (record) => record.value },
          { title: "Encoding", value: (record) => record.encoding },
        ], fetched.records));
        offset.value = fetched.next_offset;
      },
    }, labelled("Partition", partition), labelled("From offset", offset), labelled("Up to", maxRecords),
    element("button", { type: "submit", className: "quiet", text: "Show records" }));
  }
}

class GroupsView {
  mount(container) {
    this.selectedGroup = null;
    this.list = element("div");
    this.detail = element("section", { className: "panel", hidden: true });
    replaceContent(container, element("h2", { text: "Consumer groups" }), this.list, this.detail);
  }

  async refresh() {
    const groups = await fetchJson("/groups");
    replaceContent(this.list, dataTable([
      { title: "Group", value: (group) => group.group_id },
      { title: "Members", numeric: true, value: (group) => formatCount(group.members.length) },
      { title: "Generation", numeric: true, value: (group) => String(group.generation) },
      { title: "Lag", numeric: true, value: (group) => formatCount(group.total_lag) },
    ], groups, {
      onSelect: (group) => { this.selectedGroup = group.group_id; this.refresh(); },
      isSelected: (group) => group.group_id === this.selectedGroup,
    }));

    const group = groups.find((each) => each.group_id === this.selectedGroup);
    this.detail.hidden = !group;
    if (!group) return;
    replaceContent(this.detail,
      element("h2", { text: `Group ${group.group_id}` }),
      element("h3", { text: "Committed offsets" }),
      dataTable([
        { title: "Topic", value: (partition) => partition.topic },
        { title: "Partition", numeric: true, value: (partition) => String(partition.partition) },
        { title: "Committed", numeric: true, value: (partition) => formatCount(partition.committed_offset) },
        { title: "Available", numeric: true, value: (partition) => formatCount(partition.high_watermark) },
        { title: "Lag", numeric: true, value: (partition) => formatCount(partition.lag) },
      ], group.partitions),
      element("h3", { text: "Members" }),
      dataTable([
        { title: "Member", value: (member) => member.member_id },
        { title: "Subscribed to", value: (member) => member.topics.join(", ") },
        { title: "Reads", wrap: true, value: (member) => member.assigned_partitions.map((each) => `${each.topic}-${each.partition}`).join(", ") || "nothing" },
      ], group.members));
  }
}

class BrokersView {
  mount(container) {
    this.selectedBroker = null;
    this.list = element("div");
    this.detail = element("section", { className: "panel", hidden: true });
    replaceContent(container, element("h2", { text: "Brokers" }), this.list, this.detail);
  }

  async refresh() {
    const brokers = await fetchJson("/brokers");
    replaceContent(this.list, dataTable([
      { title: "Broker", value: (broker) => `${broker.id}${broker.is_controller ? " (controller)" : ""}` },
      { title: "Address", value: (broker) => broker.address },
      { title: "State", value: (broker) => this.stateOf(broker) },
      { title: "Started", value: (broker) => (broker.status ? formatDateTime(broker.status.started_at) : null) },
      { title: "Partitions", numeric: true, value: (broker) => formatCount(broker.status?.hosted_partitions) },
      { title: "Leads", numeric: true, value: (broker) => formatCount(broker.status?.led_partitions) },
      { title: "Stored", numeric: true, value: (broker) => formatBytes(broker.status?.stored_bytes) },
      { title: "Records in", numeric: true, value: (broker) => formatCount(broker.status?.traffic.records_produced) },
      { title: "Records out", numeric: true, value: (broker) => formatCount(broker.status?.traffic.records_fetched) },
      { title: "Failed requests", numeric: true, value: (broker) => formatCount(broker.status?.traffic.requests_failed) },
    ], brokers, {
      onSelect: (broker) => this.select(broker.id),
      isSelected: (broker) => broker.id === this.selectedBroker,
    }));
    if (this.selectedBroker !== null) await this.followLog();
  }

  stateOf(broker) {
    if (!broker.is_alive) return pill("down", "unavailable");
    if (!broker.status) return pill("not answering", "degraded");
    if (!broker.status.metadata_is_current) return pill("catching up", "degraded");
    return pill("alive", "healthy");
  }

  async select(brokerId) {
    this.selectedBroker = brokerId;
    this.lastLogSequence = 0;
    this.log = element("div", { className: "log", role: "log", "aria-label": `Log of broker ${brokerId}`, tabIndex: 0 });
    this.logLevel = element("select", { onchange: () => this.restartLog() },
      ...["INFO", "WARN", "ERROR"].map((level) => element("option", { value: level, text: level })));
    this.configuration = element("div");
    replaceContent(this.detail,
      element("h2", { text: `Broker ${brokerId}` }),
      element("h3", { text: "Log" }),
      element("div", { className: "form-row" }, labelled("Lowest level shown", this.logLevel)),
      this.log,
      element("h3", { text: "Configuration" }), this.configuration);
    this.detail.hidden = false;
    await Promise.all([this.refresh(), this.showConfiguration()]);
  }

  restartLog() {
    this.lastLogSequence = 0;
    replaceContent(this.log);
    this.followLog();
  }

  async followLog() {
    const brokerId = this.selectedBroker;
    const path = `/brokers/${brokerId}/logs?after=${this.lastLogSequence}&level=${this.logLevel.value}`;
    const lines = await fetchJson(path).catch(() => []);
    if (brokerId !== this.selectedBroker || !lines.length) return;
    const wasAtEnd = this.log.scrollTop + this.log.clientHeight >= this.log.scrollHeight - 4;
    for (const line of lines) {
      this.log.append(element("div", { className: line.level, text: `${formatDateTime(line.timestamp)}  ${line.level}  ${line.message}` }));
    }
    this.lastLogSequence = lines[lines.length - 1].sequence;
    if (wasAtEnd) this.log.scrollTop = this.log.scrollHeight;
  }

  async showConfiguration() {
    const brokerId = this.selectedBroker;
    const configuration = await perform(() => fetchJson(`/brokers/${brokerId}/configuration`));
    if (!configuration || brokerId !== this.selectedBroker) return;

    const effective = dataTable([
      { title: "Setting", value: ([setting]) => setting },
      { title: "Value in use", wrap: true, value: ([, value]) => value },
    ], Object.entries(configuration.effective_settings));
    replaceContent(this.configuration,
      element("p", { className: "muted", text: "Settings the broker is running with, including defaults and overrides from its environment and command line." }),
      effective,
      element("h3", { text: "Configuration file" }),
      configuration.file_path === null
        ? element("p", { className: "muted", text: "This broker was started without a configuration file, so there is nothing to edit." })
        : this.fileEditor(brokerId, configuration));
  }

  fileEditor(brokerId, configuration) {
    const editor = element("textarea", { value: configuration.file_content ?? "", spellcheck: false, "aria-label": "Configuration file content" });
    return element("form", {
      onsubmit: async (event) => {
        event.preventDefault();
        await perform(() => fetchJson(`/brokers/${brokerId}/configuration`, { method: "PUT", body: { content: editor.value } }),
          `The configuration file of broker ${brokerId} was saved. It takes effect when the broker restarts.`);
      },
    },
    element("p", {}, element("code", { text: configuration.file_path })),
    element("p", { className: "muted", text: "The broker checks the file before saving it. Changes apply the next time the broker starts; settings given through its environment or command line still take precedence." }),
    editor,
    element("div", { className: "form-row" }, element("button", { type: "submit", text: "Save configuration file" })));
  }
}

class MetricsView {
  mount(container) {
    this.charts = element("div", { className: "charts" });
    replaceContent(container,
      element("h2", { text: "Metrics" }),
      element("p", { className: "muted", text: "Recent history kept in the gateway's memory. For long-term storage, scrape /metrics with Prometheus using the access token as a bearer token." }),
      element("div", { className: "form-row" },
        element("button", { type: "button", className: "quiet", text: "Download history as CSV", onclick: () => this.downloadCsv() })),
      this.charts);
  }

  async refresh() {
    const { samples } = await fetchJson("/metrics/history");
    const topics = [...new Set(samples.flatMap((sample) => Object.keys(sample.topic_records_in_per_second)))].sort();
    replaceContent(this.charts,
      ...trafficCharts(samples),
      lineChart("Requests per second", samples, [
        { label: "all", color: COLOR_IN, value: (sample) => sample.requests_per_second },
        { label: "failed", color: "var(--unavailable)", value: (sample) => sample.failed_requests_per_second },
      ], perSecond),
      lineChart("Consumer lag (records)", samples,
        [{ label: "lag", color: COLOR_OUT, value: (sample) => sample.total_consumer_lag }], formatCount),
      lineChart("Data size (one copy, replicas not counted)", samples,
        [{ label: "size", color: COLOR_IN, value: (sample) => sample.stored_bytes }], formatBytes),
      lineChart("Replication health (partitions)", samples, [
        { label: "under-replicated", color: "var(--degraded)", value: (sample) => sample.under_replicated_partitions },
        { label: "offline", color: "var(--unavailable)", value: (sample) => sample.offline_partitions },
      ], formatCount),
      ...topics.map((topic) => lineChart(`Records into ${topic} per second`, samples,
        [{ label: "in", color: COLOR_IN, value: (sample) => sample.topic_records_in_per_second[topic] ?? 0 }], perSecond)));
  }

  async downloadCsv() {
    const response = await perform(() => request("/metrics/history?format=csv"));
    if (!response) return;
    const link = element("a", { href: URL.createObjectURL(await response.blob()), download: "eventstream-metrics.csv", hidden: true });
    document.body.append(link);
    link.click();
    link.remove();
    // Revoking right away can cancel a download the browser has not started yet.
    setTimeout(() => URL.revokeObjectURL(link.href), 60_000);
  }
}

/* ---------- Putting it together ---------- */

const views = {
  overview: new OverviewView(),
  topics: new TopicsView(),
  groups: new GroupsView(),
  brokers: new BrokersView(),
  metrics: new MetricsView(),
};
const viewContainer = document.getElementById("view");
const healthSummary = document.getElementById("health-summary");
const signInDialog = document.getElementById("sign-in");
let currentView = null;
let refreshTimer = null;

async function refreshEverything() {
  if (!session.token) return;
  try {
    const health = await fetchJson("/health");
    healthSummary.textContent = health.status;
    healthSummary.dataset.status = health.status;
    await currentView.refresh();
    if (noticeElement.dataset.kind === "connection") clearNotice();
  } catch (failure) {
    if (failure.status === 401) {
      askForToken("That access token was not accepted.");
      return;
    }
    healthSummary.textContent = "unavailable";
    healthSummary.dataset.status = "unavailable";
    notify(`The cluster cannot be reached: ${failure.message}`, "connection");
  }
}

function show(viewName) {
  for (const tab of document.querySelectorAll(".tabs button")) {
    if (tab.dataset.view === viewName) tab.setAttribute("aria-current", "page");
    else tab.removeAttribute("aria-current");
  }
  currentView = views[viewName];
  currentView.mount(viewContainer);
  refreshEverything();
}

function askForToken(problem) {
  clearInterval(refreshTimer);
  session.forget();
  const error = document.getElementById("sign-in-error");
  error.textContent = problem ?? "";
  error.hidden = !problem;
  if (!signInDialog.open) signInDialog.showModal();
}

function start() {
  clearInterval(refreshTimer);
  refreshTimer = setInterval(refreshEverything, REFRESH_INTERVAL_MS);
  show(document.querySelector(".tabs button[aria-current]")?.dataset.view ?? "overview");
}

document.querySelector(".tabs").addEventListener("click", (event) => {
  const viewName = event.target.dataset?.view;
  if (viewName) {
    clearNotice();
    show(viewName);
    viewContainer.focus();
  }
});

document.getElementById("sign-in-form").addEventListener("submit", () => {
  session.remember(document.getElementById("access-token").value);
  document.getElementById("access-token").value = "";
  start();
});

signInDialog.addEventListener("cancel", (event) => event.preventDefault());
document.getElementById("sign-out").addEventListener("click", () => askForToken());

if (session.token) start();
else askForToken();

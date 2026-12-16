/* Cairn — a reading feed for AI/ML papers.
   Vanilla ES modules, no build step. The pipeline publishes a materialised JSON
   API under api/v1/; this app reads it, ranks nothing, and keeps your saved
   papers and notes in IndexedDB so they survive a reload and work offline. */

const API = "api/v1";
const DB_NAME = "cairn";
const DB_VERSION = 1;

const state = {
  feed: null,
  meta: null,
  topics: [],
  digest: null,
  saved: new Map(),
  query: "",
  topic: "all",
  error: null,
};

/* ---------- storage ---------- */

function openDb() {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);
    request.onupgradeneeded = (event) => {
      const db = request.result;
      // v1: one store keyed by the paper id. Later versions add stores or indexes
      // here, guarded by oldVersion, instead of rewriting the database.
      if (event.oldVersion < 1) {
        const store = db.createObjectStore("saved", { keyPath: "id" });
        store.createIndex("saved_at", "saved_at");
      }
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

async function withStore(mode, run) {
  const db = await openDb();
  return new Promise((resolve, reject) => {
    const tx = db.transaction("saved", mode);
    const store = tx.objectStore("saved");
    let result;
    try {
      result = run(store);
    } catch (error) {
      reject(error);
      return;
    }
    tx.oncomplete = () => resolve(result);
    tx.onerror = () => reject(tx.error);
    tx.onabort = () => reject(tx.error);
  });
}

const store = {
  async all() {
    const db = await openDb();
    return new Promise((resolve, reject) => {
      const request = db.transaction("saved").objectStore("saved").getAll();
      request.onsuccess = () => resolve(request.result || []);
      request.onerror = () => reject(request.error);
    });
  },
  put(record) { return withStore("readwrite", (s) => s.put(record)); },
  remove(id) { return withStore("readwrite", (s) => s.delete(id)); },
};

/* ---------- data ---------- */

async function getJson(path) {
  const response = await fetch(`${path}?v=${Date.now()}`, { cache: "no-cache" });
  if (!response.ok) throw new Error(`${path} responded ${response.status}`);
  return response.json();
}

async function loadAll() {
  const [feed, meta, topics, digest] = await Promise.all([
    getJson(`${API}/feed.json`),
    getJson(`${API}/meta.json`),
    getJson(`${API}/topics.json`),
    getJson(`${API}/digest.json`),
  ]);
  state.feed = feed.items || [];
  state.meta = meta;
  state.topics = topics.topics || [];
  state.digest = digest;
  state.error = null;
}

/* ---------- helpers ---------- */

const $ = (selector, root = document) => root.querySelector(selector);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function dayLabel(iso) {
  if (!iso) return "date unknown";
  const date = new Date(`${iso}T00:00:00`);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleDateString(undefined, { day: "numeric", month: "short", year: "numeric" });
}

function authorsLine(item) {
  if (!item.authors || !item.authors.length) return "Authors not listed";
  const shown = item.authors.slice(0, 3).join(", ");
  return item.author_count > 3 ? `${shown} and ${item.author_count - 3} more` : shown;
}

function visibleItems() {
  const query = state.query.trim().toLowerCase();
  return state.feed.filter((item) => {
    if (state.topic !== "all" && !item.topics.includes(state.topic)) return false;
    if (!query) return true;
    const haystack = `${item.title} ${item.abstract} ${item.authors.join(" ")} ${item.venue || ""}`.toLowerCase();
    return query.split(/\s+/).every((word) => haystack.includes(word));
  });
}

function itemCard(item) {
  const saved = state.saved.has(item.id);
  return `<li><a class="item" href="#/paper/${encodeURIComponent(item.id)}">
    <div class="row">
      ${item.is_new ? '<span class="badge">New</span>' : ""}
      ${saved ? '<span class="badge plain">Saved</span>' : ""}
      <span class="score" title="Ranking score">${item.score.toFixed(2)}</span>
    </div>
    <h2>${esc(item.title)}</h2>
    <div class="sub"><span>${esc(item.venue || "Preprint")}</span><span>${esc(dayLabel(item.published))}</span><span>${item.cited_by} cited</span></div>
    ${item.matched_terms && item.matched_terms.length
      ? `<div class="terms">${item.matched_terms.map((t) => `<span class="term">${esc(t)}</span>`).join("")}</div>` : ""}
  </a></li>`;
}

/* ---------- views ---------- */

function viewToday() {
  const items = visibleItems();
  const chips = [{ id: "all", label: "All", count: state.feed.length }, ...state.topics];
  const counts = state.meta ? `${state.meta.counts.items} papers · ${state.meta.counts.new} new` : "";
  return `
    <section class="hero">
      <h1>Today's reading</h1>
      <p>${counts ? esc(counts) : "Loading the feed"} · ranked by recency, citations and how well the paper matches its topic</p>
    </section>
    <div class="controls">
      <label class="search">
        <span class="skip">Search titles, abstracts and authors</span>
        <input id="q" type="search" placeholder="Search titles, abstracts, authors" value="${esc(state.query)}" autocomplete="off">
      </label>
      <div class="chips" role="group" aria-label="Filter by topic">
        ${chips.map((t) => `<button class="chip" data-topic="${esc(t.id)}" aria-pressed="${state.topic === t.id}">${esc(t.label)}${t.count !== undefined ? ` <span class="muted">${t.count}</span>` : ""}</button>`).join("")}
      </div>
    </div>
    ${items.length ? `<ul class="list">${items.map(itemCard).join("")}</ul>` : emptyState()}`;
}

function emptyState() {
  if (state.error) {
    return `<div class="empty"><strong>The feed could not be loaded.</strong>${esc(state.error)}. The pipeline may not have run yet.</div>`;
  }
  if (state.query || state.topic !== "all") {
    return `<div class="empty"><strong>Nothing matches that filter.</strong>Try another topic, or clear the search.</div>`;
  }
  return `<div class="empty"><strong>No papers in the window yet.</strong>The pipeline fills this list on its next run.</div>`;
}

function viewPaper(id) {
  const item = state.feed.find((entry) => entry.id === id);
  if (!item) return `<div class="empty"><strong>That paper is not in this feed.</strong>It may have aged out of the window. <a href="#/today">Back to today</a></div>`;
  const saved = state.saved.get(item.id);
  const parts = item.score_parts || {};
  const bar = (label, value) => `<div class="bar"><span>${label}</span><span class="track"><span class="fill" style="width:${Math.round((value || 0) * 100)}%"></span></span><span class="val">${(value || 0).toFixed(2)}</span></div>`;
  const related = state.feed
    .filter((other) => other.id !== item.id && other.topics.some((t) => item.topics.includes(t)))
    .slice(0, 4);
  return `
  <article class="paper">
    <div class="row">${item.is_new ? '<span class="badge">New</span>' : ""}<span class="badge plain">${esc(item.topics.join(" · "))}</span></div>
    <h1>${esc(item.title)}</h1>
    <div class="sub">${esc(authorsLine(item))}<br>${esc(item.venue || "Preprint")} · ${esc(dayLabel(item.published))} · ${item.cited_by} cited</div>
    <div class="actions">
      <button class="primary" id="save" data-saved="${Boolean(saved)}">${saved ? "Saved" : "Save for later"}</button>
      ${item.url ? `<a class="linkbtn" href="${esc(item.url)}" target="_blank" rel="noopener">Open the paper</a>` : ""}
    </div>
    <p class="abstract">${esc(item.abstract || "No abstract was available from the source for this record.")}</p>
    <div class="panel">
      <h2>Why this ranked here</h2>
      <div class="bars">
        ${bar("Recency", parts.recency)}
        ${bar("Citations", parts.citations)}
        ${bar("Topic match", parts.topic_fit)}
      </div>
      <p class="hint">Score ${item.score.toFixed(2)} = 0.45 recency + 0.30 citations + 0.25 topic match, over ${item.age_days} day${item.age_days === 1 ? "" : "s"}. Matched on: ${esc((item.matched_terms || []).join(", ") || "—")}.</p>
    </div>
    <div class="panel">
      <h2>Your note</h2>
      <textarea id="note" placeholder="What do you want to remember about this paper?">${esc(saved ? saved.note || "" : "")}</textarea>
      <p class="hint">Notes are stored in this browser only, with the saved paper. Nothing is uploaded.</p>
    </div>
    ${related.length ? `<div class="panel"><h2>Also in this topic</h2><ul class="list">${related.map(itemCard).join("")}</ul></div>` : ""}
  </article>`;
}

function viewSaved() {
  const saved = [...state.saved.values()].sort((a, b) => (b.saved_at || "").localeCompare(a.saved_at || ""));
  const body = saved.length
    ? `<ul class="list">${saved.map((record) => {
        const item = state.feed.find((entry) => entry.id === record.id);
        const title = item ? item.title : record.title;
        return `<li><a class="item" href="#/paper/${encodeURIComponent(record.id)}">
          <h2>${esc(title)}</h2>
          <div class="sub"><span>Saved ${esc(dayLabel((record.saved_at || "").slice(0, 10)))}</span>${record.note ? `<span>${esc(record.note.slice(0, 90))}</span>` : ""}</div>
        </a></li>`;
      }).join("")}</ul>`
    : `<div class="empty"><strong>Nothing saved yet.</strong>Open a paper and tap save; it stays on this device.</div>`;
  return `
    <section class="hero"><h1>Saved</h1><p>${saved.length} paper${saved.length === 1 ? "" : "s"} kept in this browser</p></section>
    ${body}
    ${saved.length ? `<div class="actions"><button class="ghost" id="export">Export as Markdown</button></div>` : ""}`;
}

function viewDigest() {
  if (!state.digest) return `<div class="empty"><strong>No digest yet.</strong>The pipeline writes one with each run.</div>`;
  const meta = state.meta || {};
  const topics = state.digest.per_topic.map((topic) => `
    <div class="digest-topic">
      <h2>${esc(topic.label)}</h2>
      <div class="sub">${topic.count} paper${topic.count === 1 ? "" : "s"} · ${topic.new_count} new</div>
      ${topic.top.length ? `<ol>${topic.top.map((entry) => `<li><a href="#/paper/${encodeURIComponent(entry.id)}">${esc(entry.title)}</a> <span class="score">${entry.score.toFixed(2)}</span></li>`).join("")}</ol>` : ""}
    </div>`).join("");
  const errors = (meta.errors || []).length
    ? `<div class="panel"><h2>Partial run</h2><p class="hint">${meta.errors.map((e) => `${esc(e.topic)}: ${esc(e.error)}`).join("<br>")}</p></div>` : "";
  return `
    <section class="hero"><h1>Digest</h1><p>What the last run found, per topic</p></section>
    ${topics}
    ${errors}
    <div class="panel">
      <h2>This run</h2>
      <dl class="kv">
        <dt>Generated</dt><dd>${esc(meta.generated_at || "—")}</dd>
        <dt>Source</dt><dd>${esc(meta.source || "—")} (${esc(meta.source_url || "")})</dd>
        <dt>Window</dt><dd>${esc(meta.window_days ?? "—")} days</dd>
        <dt>Items</dt><dd>${esc(meta.counts?.items ?? 0)} (${esc(meta.counts?.new ?? 0)} new)</dd>
        <dt>Pipeline</dt><dd>v${esc(meta.pipeline_version || "—")}</dd>
      </dl>
    </div>`;
}

/* ---------- routing ---------- */

function parseRoute() {
  const hash = location.hash.replace(/^#\/?/, "");
  const [section, ...rest] = hash.split("/");
  if (section === "paper" && rest.length) return { name: "paper", id: decodeURIComponent(rest.join("/")) };
  if (section === "saved") return { name: "saved" };
  if (section === "digest") return { name: "digest" };
  return { name: "today" };
}

function render() {
  const route = parseRoute();
  const main = $("#main");
  if (route.name === "paper") main.innerHTML = viewPaper(route.id);
  else if (route.name === "saved") main.innerHTML = viewSaved();
  else if (route.name === "digest") main.innerHTML = viewDigest();
  else main.innerHTML = viewToday();

  document.querySelectorAll(".tabs a").forEach((link) => {
    const active = link.dataset.route === (route.name === "paper" ? "today" : route.name);
    if (active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  });

  const count = $("#saved-count");
  if (count) {
    count.textContent = String(state.saved.size);
    count.hidden = state.saved.size === 0;
  }
  const meta = $("#foot-meta");
  if (meta && state.meta) {
    meta.textContent = `Data: ${state.meta.source}, ${state.meta.window_days}-day window, generated ${state.meta.generated_at}.`;
  }

  wire(route);
  window.scrollTo({ top: 0, behavior: "instant" in window ? "instant" : "auto" });
}

function wire(route) {
  const search = $("#q");
  if (search) {
    search.addEventListener("input", (event) => {
      state.query = event.target.value;
      const list = $(".list");
      const items = visibleItems();
      if (list) list.outerHTML = items.length ? `<ul class="list">${items.map(itemCard).join("")}</ul>` : emptyState();
      else $(".empty")?.remove();
    });
  }
  document.querySelectorAll(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      state.topic = chip.dataset.topic;
      render();
    });
  });

  if (route.name === "paper") {
    const save = $("#save");
    const note = $("#note");
    save?.addEventListener("click", async () => {
      const id = route.id;
      const item = state.feed.find((entry) => entry.id === id);
      if (state.saved.has(id)) {
        await store.remove(id);
        state.saved.delete(id);
        save.textContent = "Save for later";
        save.dataset.saved = "false";
      } else {
        const record = { id, title: item?.title || "", note: note?.value || "", saved_at: new Date().toISOString() };
        await store.put(record);
        state.saved.set(id, record);
        save.textContent = "Saved";
        save.dataset.saved = "true";
      }
      const count = $("#saved-count");
      if (count) { count.textContent = String(state.saved.size); count.hidden = state.saved.size === 0; }
    });
    note?.addEventListener("change", async () => {
      const id = route.id;
      if (!state.saved.has(id)) return;
      const record = { ...state.saved.get(id), note: note.value, updated_at: new Date().toISOString() };
      await store.put(record);
      state.saved.set(id, record);
    });
  }

  if (route.name === "saved") {
    $("#export")?.addEventListener("click", () => {
      const lines = [...state.saved.values()].map((record) => {
        const item = state.feed.find((entry) => entry.id === record.id);
        return `- [${item ? item.title : record.title}](${item?.url || ""})${record.note ? `\n  - ${record.note}` : ""}`;
      });
      const blob = new Blob([`# Cairn — saved papers\n\n${lines.join("\n")}\n`], { type: "text/markdown" });
      const link = document.createElement("a");
      link.href = URL.createObjectURL(blob);
      link.download = "cairn-saved.md";
      link.click();
      URL.revokeObjectURL(link.href);
    });
  }
}

/* ---------- boot ---------- */

function setOffline() {
  const banner = $("#offline");
  if (banner) banner.hidden = navigator.onLine;
}

async function boot() {
  window.addEventListener("hashchange", render);
  window.addEventListener("online", setOffline);
  window.addEventListener("offline", setOffline);
  setOffline();

  try {
    const records = await store.all();
    state.saved = new Map(records.map((record) => [record.id, record]));
  } catch (error) {
    console.warn("saved papers unavailable", error);
  }

  render();
  try {
    await loadAll();
  } catch (error) {
    state.error = error.message;
  }
  render();

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("sw.js").catch((error) => console.warn("service worker", error));
  }
}

boot();

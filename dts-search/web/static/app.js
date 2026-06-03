/* DTS Search — Frontend JS */

const state = {
  q: "",
  page: 1,
  endpoint: null,
  collection: null,
  language: null,
  format: null,
  total: 0,
  pages: 1,
};

// ─── Search ─────────────────────────────────────────────────────

async function doSearch(page = 1) {
  state.page = page;
  state.q = document.getElementById("q").value.trim() || "*:*";

  const params = new URLSearchParams({ q: state.q, page: state.page });
  if (state.endpoint) params.set("endpoint", state.endpoint);
  if (state.collection) params.set("collection", state.collection);
  if (state.language) params.set("language", state.language);
  if (state.format) params.set("format", state.format);

  showLoading();

  try {
    const resp = await fetch(`/search?${params}`);
    if (!resp.ok) {
      const err = await resp.json().catch(() => ({ detail: resp.statusText }));
      showError(err.detail || "Search failed");
      return;
    }
    const data = await resp.json();
    renderResults(data);
  } catch (e) {
    showError("Could not connect to the search service. Is Solr running?");
  }
}

// ─── Render ─────────────────────────────────────────────────────

function renderResults(data) {
  const layout = document.getElementById("layout");
  const emptyState = document.getElementById("empty-state");

  state.total = data.total;
  state.pages = data.pages;

  if (data.total === 0) {
    layout.style.display = "none";
    emptyState.style.display = "block";
    return;
  }

  layout.style.display = "grid";
  emptyState.style.display = "none";

  // Meta
  const meta = document.getElementById("results-meta");
  const start = (data.page - 1) * data.page_size + 1;
  const end = Math.min(data.page * data.page_size, data.total);
  meta.innerHTML = `Showing <strong>${start}–${end}</strong> of <strong>${data.total.toLocaleString()}</strong> passages`;

  // Results
  const container = document.getElementById("results");
  container.innerHTML = data.results.map(renderCard).join("");

  // Facets
  renderFacets(data.facets);

  // Pagination
  renderPagination(data.page, data.pages);
}

function renderCard(doc) {
  const title = escapeHtml(doc.title || "Untitled");
  const author = escapeHtml(doc.author || "Unknown author");
  const ref = escapeHtml(doc.passage_ref || "");
  const endpointUrl = escapeHtml(doc.dts_endpoint || "");
  const endpointName = escapeHtml(doc.dts_endpoint_name || endpointUrl);
  const collectionTitle = escapeHtml(doc.collection_title || "");
  const language = escapeHtml(doc.language || "");
  const fmt = doc.format || "";
  const length = doc.passage_length != null ? `${doc.passage_length.toLocaleString()} chars` : "";
  const lastCrawled = doc.last_crawled ? new Date(doc.last_crawled).toLocaleDateString() : "";

  const highlightHtml = (doc.highlights || []).length > 0
    ? doc.highlights.map(h => `<p>${sanitizeHighlight(h)}</p>`).join("")
    : `<p>${escapeHtml((doc.passage_text || "").slice(0, 300))}…</p>`;

  const fmtBadgeClass = fmt.includes("html") ? "format-html" : fmt.includes("xml") ? "format-xml" : "format-text";
  const fmtLabel = fmt.split("/").pop() || fmt;

  const passageUri = passageDocumentUri(doc);
  const passageUriEscaped = escapeHtml(passageUri);

  return `
<div class="result-card">
  <div class="result-header">
    <div>
      <div class="result-title">${title}</div>
      <div class="result-author">${author}${ref ? ` · §${ref}` : " · full document"}</div>
    </div>
    <div class="result-badges">
      ${language ? `<span class="badge lang">${language}</span>` : ""}
      <span class="badge ${fmtBadgeClass}">${fmtLabel}</span>
    </div>
  </div>

  <div class="result-passage">${highlightHtml}</div>

  <div class="result-meta">
    <span>🔗 <a href="${endpointUrl}" target="_blank" rel="noopener" class="btn-link" title="${endpointUrl}">${endpointName}</a></span>
    ${collectionTitle ? `<span>📁 ${collectionTitle}</span>` : ""}
    ${length ? `<span>📏 ${length}</span>` : ""}
    ${lastCrawled ? `<span>🕒 ${lastCrawled}</span>` : ""}
  </div>

  <div class="result-actions">
    <a href="${passageUriEscaped}" target="_blank" rel="noopener" class="btn-link" title="${passageUriEscaped}">↗ Open passage URI</a>
  </div>
</div>`;
}

function renderFacets(facets) {
  renderFacetGroup("endpoint", facets.dts_endpoint || [], "endpoint");
  renderFacetGroup("collection", facets.collection || [], "collection");
  renderFacetGroup("language", facets.language || [], "language");
  renderFacetGroup("format", facets.format || [], "format");
}

function renderFacetGroup(name, values, filterKey) {
  const list = document.getElementById(`facet-${name}-list`);
  if (!list) return;
  const current = state[filterKey];
  list.innerHTML = values.slice(0, 15).map(({ value, label, count }) => {
    const checked = current === value ? "checked" : "";
    const display = label || value;
    return `
<li>
  <label>
    <input type="checkbox" ${checked} onchange="toggleFilter('${filterKey}', '${escapeAttr(value)}', this.checked)"/>
    <span class="facet-label" title="${escapeAttr(display)}">${escapeHtml(display)}</span>
    <span class="facet-count">${count}</span>
  </label>
</li>`;
  }).join("");
}

function renderPagination(current, total) {
  const el = document.getElementById("pagination");
  if (total <= 1) { el.innerHTML = ""; return; }

  const range = paginationRange(current, total);
  el.innerHTML = [
    `<button class="page-btn" onclick="doSearch(${current - 1})" ${current === 1 ? "disabled" : ""}>‹ Prev</button>`,
    ...range.map(p => p === "…"
      ? `<span class="page-btn" style="cursor:default">…</span>`
      : `<button class="page-btn ${p === current ? "active" : ""}" onclick="doSearch(${p})">${p}</button>`
    ),
    `<button class="page-btn" onclick="doSearch(${current + 1})" ${current === total ? "disabled" : ""}>Next ›</button>`,
  ].join("");
}

function paginationRange(current, total) {
  if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
  const pages = [1];
  if (current > 3) pages.push("…");
  for (let p = Math.max(2, current - 1); p <= Math.min(total - 1, current + 1); p++) pages.push(p);
  if (current < total - 2) pages.push("…");
  pages.push(total);
  return pages;
}

// ─── Filters ────────────────────────────────────────────────────

function toggleFilter(key, value, checked) {
  state[key] = checked ? value : null;
  doSearch(1);
}

// ─── Loading / Error states ──────────────────────────────────────

function showLoading() {
  document.getElementById("layout").style.display = "none";
  document.getElementById("empty-state").style.display = "none";
  document.getElementById("results-meta").innerHTML = '<div class="spinner"></div>';
}

function showError(msg) {
  document.getElementById("layout").style.display = "none";
  document.getElementById("empty-state").style.display = "block";
  document.getElementById("empty-state").innerHTML = `
    <div class="error-msg">${escapeHtml(msg)}</div>
    <p>Make sure Solr is running and has been indexed.</p>
  `;
}

// ─── Helpers ────────────────────────────────────────────────────

function passageDocumentUri(doc) {
  const endpoint = (doc.dts_endpoint || "").replace(/\/$/, "");
  const resource = doc.document_id;
  const ref = doc.passage_ref;
  if (endpoint && resource) {
    const params = new URLSearchParams({ resource });
    if (ref) params.set("ref", ref);
    return `${endpoint}/document?${params}`;
  }
  return doc.id || "";
}

function escapeHtml(str) {
  if (!str) return "";
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

function escapeAttr(str) {
  return String(str || "").replace(/'/g, "\\'");
}

function sanitizeHighlight(html) {
  return String(html || "")
    .replace(/&/g, "&amp;")
    .replace(/<(?!\/?em>)/g, "&lt;")
    .replace(/(<\/?(em)>)/g, (m) => m);
}

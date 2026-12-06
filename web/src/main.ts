import "@fontsource/literata/400.css";
import "@fontsource/literata/400-italic.css";
import "@fontsource/literata/600.css";
import "@fontsource/source-sans-3/400.css";
import "@fontsource/source-sans-3/600.css";
import "./style.css";

type Hit = {
  id: string;
  filesize: number | null;
  extension: string;
  author: string;
  title: string;
  year: string;
  language: string;
  isbns: string[];
  archive_bytes: number | null;
  large_piece: boolean;
  downloadable: boolean;
};

type Health = {
  db_path: string;
  bind: string;
  records: number;
};

type Progress = {
  peers: number;
  connecting: number;
  speed_bps: number;
  progress_bytes: number;
  total_bytes: number;
  finished: boolean;
  error?: string;
};

const PEER_WAIT_MS = 45_000;
const activePolls = new Set<AbortController>();
const retainedUrls = new Set<string>();
const retainedBlobs = new Set<string>();

const downloadClass =
  "rounded-full bg-moss px-4 py-1.5 text-sm font-semibold text-on-moss transition hover:bg-moss-dark focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-moss";

const form = document.querySelector<HTMLFormElement>("#search-form");
const input = document.querySelector<HTMLInputElement>("#q");
const extensionSelect = document.querySelector<HTMLSelectElement>("#extension");
const languageSelect = document.querySelector<HTMLSelectElement>("#language");
const hint = document.querySelector<HTMLElement>("#hint");
const statusEl = document.querySelector<HTMLElement>("#status");
const results = document.querySelector<HTMLElement>("#results");
const queueList = document.querySelector<HTMLElement>("#queue");
const queueEmpty = document.querySelector<HTMLElement>("#queue-empty");
const count = document.querySelector<HTMLElement>("#count");
const footer = document.querySelector<HTMLElement>("#footer");
const themeToggleEl = document.querySelector<HTMLButtonElement>("#theme-toggle");

if (
  !form ||
  !input ||
  !extensionSelect ||
  !languageSelect ||
  !hint ||
  !statusEl ||
  !results ||
  !queueList ||
  !queueEmpty ||
  !count ||
  !footer ||
  !themeToggleEl
) {
  throw new Error("page is missing a root element");
}

const searchForm = form;
const queryInput = input;
const extensionFilter = extensionSelect;
const languageFilter = languageSelect;
const hintEl = hint;
const statusLine = statusEl;
const resultList = results;
const queueEl = queueList;
const queueEmptyEl = queueEmpty;
const countEl = count;
const footerEl = footer;
const themeToggle = themeToggleEl;

const THEME_KEY = "alexandria-theme";

function storedTheme(): "light" | "dark" | null {
  try {
    const value = localStorage.getItem(THEME_KEY);
    if (value === "light" || value === "dark") {
      return value;
    }
  } catch {
    // Storage can be blocked. The page still follows the system theme.
  }
  return null;
}

function systemTheme(): "light" | "dark" {
  return window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

function applyTheme(theme: "light" | "dark"): void {
  document.documentElement.setAttribute("data-theme", theme);
  const dark = theme === "dark";
  themeToggle.setAttribute("aria-pressed", dark ? "true" : "false");
  themeToggle.setAttribute("aria-label", dark ? "Switch to light mode" : "Switch to dark mode");
}

function setupTheme(): void {
  applyTheme(storedTheme() ?? systemTheme());
  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => {
    if (storedTheme() === null) {
      applyTheme(systemTheme());
    }
  });
  themeToggle.addEventListener("click", () => {
    const next = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
    try {
      localStorage.setItem(THEME_KEY, next);
    } catch {
      // Keep the choice for this view when storage is blocked.
    }
    applyTheme(next);
  });
}

type QueueEntry = {
  id: string;
  poll: AbortController | null;
  saveUrl: string;
  filename: string;
  element: HTMLLIElement;
  saveButton: HTMLButtonElement;
};

const queueItems = new Map<string, QueueEntry>();

function formatBytes(size: number | null): string {
  if (size == null || size < 0) {
    return "—";
  }
  if (size < 1024) {
    return `${size} B`;
  }
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let value = size / 1024;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${value.toFixed(value >= 10 ? 0 : 1)} ${units[unit]}`;
}

function setStatus(message: string, isError = false): void {
  statusLine.textContent = message;
  statusLine.classList.toggle("hidden", message.length === 0);
  statusLine.classList.toggle("text-danger", isError);
  statusLine.classList.toggle("text-muted", !isError);
}

function releaseRetained(keepalive = false): void {
  const urls = [...retainedUrls];
  const blobs = [...retainedBlobs];
  retainedUrls.clear();
  retainedBlobs.clear();
  for (const poll of activePolls) {
    poll.abort();
  }
  activePolls.clear();
  for (const url of urls) {
    void cancelDownload(url, keepalive);
  }
  for (const url of blobs) {
    URL.revokeObjectURL(url);
  }
}

window.addEventListener("pagehide", () => {
  releaseRetained(true);
});

function renderHits(hits: Hit[]): void {
  resultList.replaceChildren();
  countEl.textContent = hits.length === 1 ? "1 entry" : `${hits.length} entries`;
  hintEl.classList.toggle("hidden", hits.length > 0);
  if (hits.length === 0) {
    setStatus("No matching records.");
    return;
  }
  setStatus("");
  for (const hit of hits) {
    resultList.append(renderHit(hit));
  }
}

function syncQueueEmpty(): void {
  const empty = queueItems.size === 0;
  queueEmptyEl.classList.toggle("hidden", !empty);
  queueEl.classList.toggle("hidden", empty);
}

function applyResultButton(button: HTMLButtonElement, id: string): void {
  const queued = queueItems.has(id);
  button.disabled = queued;
  button.textContent = queued ? "In queue" : "Download";
  button.className = queued ? `${downloadClass} cursor-not-allowed opacity-60` : downloadClass;
}

function syncResultButtons(): void {
  const buttons = resultList.querySelectorAll<HTMLButtonElement>("button[data-record-id]");
  for (let index = 0; index < buttons.length; index += 1) {
    const button = buttons.item(index);
    const id = button?.dataset.recordId;
    if (!button || !id || button.dataset.unavailable === "true") {
      continue;
    }
    applyResultButton(button, id);
  }
}

function dismissQueueItem(id: string): void {
  const entry = queueItems.get(id);
  if (!entry) {
    return;
  }
  queueItems.delete(id);
  entry.poll?.abort();
  if (entry.saveUrl) {
    retainedBlobs.delete(entry.saveUrl);
    URL.revokeObjectURL(entry.saveUrl);
    entry.saveUrl = "";
  }
  entry.element.remove();
  syncQueueEmpty();
  syncResultButtons();
}

function enqueue(hit: Hit): void {
  if (!hit.downloadable || queueItems.has(hit.id)) {
    return;
  }
  const element = document.createElement("li");
  element.className = "border-t border-line pt-3 first:border-t-0 first:pt-0";

  const head = document.createElement("div");
  head.className = "flex items-start justify-between gap-2";
  const text = document.createElement("div");
  text.className = "min-w-0";
  const title = document.createElement("p");
  title.className = "truncate font-medium text-ink";
  title.textContent = hit.title || "Untitled";
  const meta = document.createElement("p");
  meta.className = "truncate text-xs text-muted";
  meta.textContent = [hit.author || "Unknown author", (hit.extension || "file").toUpperCase()]
    .filter((part) => part.length > 0)
    .join(" · ");
  text.append(title, meta);

  const removeButton = document.createElement("button");
  removeButton.type = "button";
  removeButton.className =
    "shrink-0 rounded px-1 text-lg leading-none text-muted transition hover:text-ink focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-moss";
  removeButton.setAttribute("aria-label", `Remove ${hit.title || "download"} from the queue`);
  removeButton.textContent = "×";

  head.append(text, removeButton);

  const barTrack = document.createElement("div");
  barTrack.className = "mt-2 hidden h-1 overflow-hidden rounded-full bg-line";
  barTrack.setAttribute("role", "progressbar");
  barTrack.setAttribute("aria-valuemin", "0");
  barTrack.setAttribute("aria-valuemax", "100");
  barTrack.setAttribute("aria-valuenow", "0");
  const barFill = document.createElement("div");
  barFill.className = "h-full bg-moss transition-[width] duration-300";
  barTrack.append(barFill);

  const rowText = document.createElement("p");
  rowText.className = "mt-1.5 text-xs text-muted";
  rowText.textContent = "Starting…";

  const saveButton = document.createElement("button");
  saveButton.type = "button";
  saveButton.className = `${downloadClass} mt-2 hidden`;
  saveButton.textContent = "Save";

  element.append(head, barTrack, rowText, saveButton);
  queueEl.append(element);

  const entry: QueueEntry = {
    id: hit.id,
    poll: null,
    saveUrl: "",
    filename: "",
    element,
    saveButton,
  };
  queueItems.set(hit.id, entry);
  syncQueueEmpty();
  syncResultButtons();

  removeButton.addEventListener("click", () => {
    dismissQueueItem(hit.id);
  });
  saveButton.addEventListener("click", () => {
    if (entry.saveUrl) {
      saveInBrowser(entry.saveUrl, entry.filename);
    }
  });

  const controller = new AbortController();
  entry.poll = controller;
  activePolls.add(controller);
  void startDownload(hit, rowText, barTrack, barFill, controller, {
    isCurrent: () => queueItems.get(hit.id)?.poll === controller,
    onReady: (_url, name) => {
      entry.filename = name;
    },
    onCollected: (blobUrl, bytes) => {
      const current = queueItems.get(hit.id);
      if (!current || current.poll !== controller) {
        return;
      }
      current.saveUrl = blobUrl;
      current.saveButton.classList.remove("hidden");
      rowText.classList.remove("text-danger");
      rowText.classList.add("text-muted");
      rowText.textContent = `Ready · ${formatBytes(bytes)}`;
    },
    onIdle: () => undefined,
  });
}

const WARN_ICON =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 20 20" fill="currentColor" class="size-4" aria-hidden="true"><path fill-rule="evenodd" d="M8.485 2.495c.673-1.167 2.357-1.167 3.03 0l6.28 10.875c.673 1.167-.17 2.625-1.516 2.625H3.72c-1.347 0-2.189-1.458-1.515-2.625L8.485 2.495zM10 6a.75.75 0 01.75.75v3.5a.75.75 0 01-1.5 0v-3.5A.75.75 0 0110 6zm0 8a1 1 0 100-2 1 1 0 000 2z" clip-rule="evenodd" /></svg>';

const INFO_ICON =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 20 20" fill="currentColor" class="size-3.5" aria-hidden="true"><path fill-rule="evenodd" d="M18 10a8 8 0 11-16 0 8 8 0 0116 0zm-7-4a1 1 0 11-2 0 1 1 0 012 0zM9 9a.75.75 0 000 1.5h.253a.25.25 0 01.244.304l-.459 2.066A1.75 1.75 0 0010.747 15H11a.75.75 0 000-1.5h-.253a.25.25 0 01-.244-.304l.459-2.066A1.75 1.75 0 009.253 9H9z" clip-rule="evenodd" /></svg>';

function fetchNote(hit: Hit): { message: string; info: boolean } | null {
  const archiveBytes = hit.archive_bytes;
  if (typeof archiveBytes === "number" && archiveBytes > 0) {
    return { message: `This requires ${formatBytes(archiveBytes)} to be downloaded.`, info: false };
  }
  if (hit.large_piece) {
    return { message: "This requires a 64 or 256 MiB piece to be downloaded.", info: true };
  }
  return null;
}

function archiveWarning(message: string, info: boolean): HTMLElement {
  const wrap = document.createElement("span");
  wrap.className = "group relative inline-flex";

  const button = document.createElement("button");
  button.type = "button";
  button.className = info
    ? "rounded text-muted/80 transition hover:text-ink focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-moss"
    : "rounded text-warn transition hover:text-warn-strong focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-moss";
  button.setAttribute("aria-label", message);
  button.innerHTML = info ? INFO_ICON : WARN_ICON;

  const tip = document.createElement("span");
  tip.setAttribute("role", "tooltip");
  tip.className =
    "pointer-events-none invisible absolute top-full left-0 z-20 mt-1.5 w-max max-w-64 rounded-md border border-line bg-paper px-2 py-1 text-left text-xs font-normal tracking-normal text-ink normal-case shadow-sm group-hover:visible group-focus-within:visible";
  tip.textContent = message;

  wrap.append(button, tip);
  return wrap;
}

function renderHit(hit: Hit): HTMLLIElement {
  const item = document.createElement("li");
  item.className = "flex flex-col gap-2 py-5";

  const row = document.createElement("div");
  row.className = "flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between";

  const text = document.createElement("div");
  text.className = "min-w-0";

  const meta = document.createElement("p");
  meta.className = "flex flex-wrap items-center gap-2 text-xs text-muted";
  const badge = document.createElement("span");
  badge.className =
    "rounded border border-line bg-surface px-1.5 py-0.5 font-semibold tracking-wider uppercase";
  badge.textContent = hit.extension || "file";
  meta.append(badge);
  const note = fetchNote(hit);
  if (note) {
    meta.append(archiveWarning(note.message, note.info));
  }
  const bits = [hit.year, hit.language, formatBytes(hit.filesize)].filter((part) => part && part !== "—");
  if (hit.filesize == null) {
    bits.push("—");
  }
  const detail = document.createElement("span");
  detail.textContent = bits.join(" · ");
  meta.append(detail);

  const title = document.createElement("h2");
  title.className = "mt-1 font-serif text-xl leading-snug font-medium text-ink";
  title.textContent = hit.title || "Untitled";

  const byline = document.createElement("p");
  byline.className = "mt-0.5 text-sm text-muted";
  byline.textContent = hit.author || "Unknown author";

  text.append(meta, title, byline);

  const actions = document.createElement("div");
  actions.className = "flex shrink-0 flex-col items-start gap-1.5 sm:items-end";
  const button = document.createElement("button");
  button.type = "button";
  button.dataset.recordId = hit.id;
  if (!hit.downloadable) {
    button.dataset.unavailable = "true";
    button.disabled = true;
    button.className = `${downloadClass} cursor-not-allowed opacity-60`;
    button.textContent = "No magnet";
  } else {
    applyResultButton(button, hit.id);
    button.addEventListener("click", () => {
      enqueue(hit);
    });
  }
  actions.append(button);
  row.append(text, actions);
  item.append(row);
  if (hit.isbns.length > 0) {
    const isbn = document.createElement("p");
    isbn.className = "text-xs tracking-wide text-muted tabular-nums";
    isbn.textContent = `ISBN ${hit.isbns.join(", ")}`;
    item.append(isbn);
  }
  return item;
}

function formatRate(bytesPerSecond: number): string {
  return `${formatBytes(bytesPerSecond)}/s`;
}

function peerLabel(progress: Progress): string {
  if (progress.peers === 1) {
    return "1 peer";
  }
  if (progress.peers > 1) {
    return `${progress.peers} peers`;
  }
  if (progress.connecting > 0) {
    return `${progress.connecting} connecting`;
  }
  return "Looking for peers";
}

function percentOf(progress: Progress): number {
  if (progress.finished) {
    return 100;
  }
  if (progress.total_bytes <= 0) {
    return 0;
  }
  return Math.min(100, Math.round((progress.progress_bytes / progress.total_bytes) * 100));
}

function amountLabel(progress: Progress): string {
  const have = formatBytes(progress.progress_bytes);
  if (progress.total_bytes > 0) {
    return `${have} out of ${formatBytes(progress.total_bytes)}`;
  }
  return have;
}

function describeProgress(progress: Progress): string {
  if (progress.error) {
    return progress.error;
  }
  if (progress.finished) {
    return `Complete · ${amountLabel(progress)}`;
  }
  return `${peerLabel(progress)} · ${formatRate(progress.speed_bps)} · ${amountLabel(progress)}`;
}

function paintProgress(
  progress: Progress,
  rowText: HTMLElement,
  barTrack: HTMLElement,
  barFill: HTMLElement,
): void {
  const pct = percentOf(progress);
  barTrack.classList.remove("hidden");
  barTrack.setAttribute("aria-valuenow", String(pct));
  barFill.style.width = `${pct}%`;
  rowText.classList.toggle("text-danger", Boolean(progress.error));
  rowText.classList.toggle("text-muted", !progress.error);
  rowText.textContent = describeProgress(progress);
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = window.setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        window.clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

async function collectDownload(url: string, signal: AbortSignal): Promise<Blob> {
  const response = await fetch(url, { signal });
  if (!response.ok) {
    const payload = (await response.json().catch(() => null)) as { error?: string } | null;
    throw new Error(payload?.error || "Could not collect the download");
  }
  const blob = await response.blob();
  const declared = response.headers.get("content-length");
  if (declared != null && declared !== "") {
    const expected = Number(declared);
    if (!Number.isFinite(expected) || blob.size !== expected) {
      throw new Error("The download ended before the whole file arrived");
    }
  } else if (blob.size === 0) {
    throw new Error("The download ended before the whole file arrived");
  }
  return blob;
}

function saveInBrowser(url: string, filename: string): void {
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.append(link);
  link.click();
  link.remove();
}

function cancelDownload(url: string, keepalive = false): Promise<void> {
  return fetch(url, { method: "DELETE", keepalive }).then(
    () => undefined,
    () => undefined,
  );
}

type DownloadHooks = {
  isCurrent: () => boolean;
  onReady: (url: string, filename: string) => void;
  onCollected: (blobUrl: string, bytes: number) => void;
  onIdle: () => void;
};

async function startDownload(
  hit: Hit,
  rowText: HTMLElement,
  barTrack: HTMLElement,
  barFill: HTMLElement,
  poll: AbortController,
  hooks: DownloadHooks,
): Promise<void> {
  const signal = poll.signal;
  rowText.classList.remove("text-danger");
  rowText.classList.add("text-muted");
  rowText.textContent = "Starting…";
  barTrack.classList.add("hidden");
  let fileUrl = "";
  let keep = false;
  try {
    const response = await fetch("/api/downloads", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: hit.id }),
      signal,
    });
    const payload = (await response.json().catch(() => ({}))) as {
      error?: string;
      url?: string;
      filename?: string;
    };
    if (!response.ok || !payload.url) {
      throw new Error(payload.error || `Could not start the download (${response.status})`);
    }
    fileUrl = payload.url;
    retainedUrls.add(fileUrl);
    hooks.onReady(fileUrl, payload.filename ?? "");
    const startedAt = Date.now();
    let sawActivity = false;
    while (!signal.aborted) {
      const statusResponse = await fetch(`${fileUrl}/status`, { signal });
      const progress = (await statusResponse.json().catch(() => null)) as Progress | { error?: string } | null;
      if (!statusResponse.ok || !progress || !("peers" in progress)) {
        const message =
          progress && "error" in progress && progress.error
            ? progress.error
            : "Lost the download status";
        throw new Error(message);
      }
      paintProgress(progress, rowText, barTrack, barFill);
      if (progress.error) {
        throw new Error(progress.error);
      }
      if (progress.finished) {
        rowText.textContent = "Copying to the browser…";
        const blob = await collectDownload(fileUrl, signal);
        const serverUrl = fileUrl;
        const objectUrl = URL.createObjectURL(blob);
        retainedBlobs.add(objectUrl);
        retainedUrls.delete(serverUrl);
        void cancelDownload(serverUrl);
        fileUrl = "";
        if (!hooks.isCurrent()) {
          retainedBlobs.delete(objectUrl);
          URL.revokeObjectURL(objectUrl);
          return;
        }
        keep = true;
        hooks.onCollected(objectUrl, blob.size);
        return;
      }
      if (progress.peers > 0 || progress.progress_bytes > 0) {
        sawActivity = true;
      }
      if (!sawActivity && Date.now() - startedAt > PEER_WAIT_MS) {
        throw new Error("No peers responded in time");
      }
      await sleep(1000, signal);
    }
  } catch (error) {
    if (signal.aborted) {
      return;
    }
    keep = false;
    if (hooks.isCurrent()) {
      barTrack.classList.add("hidden");
      rowText.classList.remove("text-muted");
      rowText.classList.add("text-danger");
      rowText.textContent = error instanceof Error ? error.message : "Download failed";
    }
  } finally {
    activePolls.delete(poll);
    if (!keep && fileUrl) {
      retainedUrls.delete(fileUrl);
      void cancelDownload(fileUrl);
    }
    if (!keep && signal.aborted && hooks.isCurrent()) {
      barTrack.classList.add("hidden");
      rowText.classList.remove("text-danger");
      rowText.classList.add("text-muted");
      rowText.textContent = "";
    }
    if (!keep) {
      hooks.onIdle();
    }
  }
}

let searchGeneration = 0;

async function runSearch(query: string): Promise<void> {
  const generation = ++searchGeneration;
  const trimmed = query.trim();
  if (!trimmed) {
    resultList.replaceChildren();
    countEl.textContent = "";
    hintEl.classList.remove("hidden");
    setStatus("");
    return;
  }
  setStatus("Searching…");
  const params = new URLSearchParams({ q: trimmed, limit: "40" });
  if (extensionFilter.value) {
    params.set("extension", extensionFilter.value);
  }
  if (languageFilter.value) {
    params.set("language", languageFilter.value);
  }
  const response = await fetch(`/api/search?${params}`);
  if (generation !== searchGeneration) {
    return;
  }
  const payload = (await response.json().catch(() => null)) as Hit[] | { error?: string } | null;
  if (generation !== searchGeneration) {
    return;
  }
  if (!response.ok || !Array.isArray(payload)) {
    const message =
      payload && !Array.isArray(payload) && payload.error ? payload.error : "Search failed";
    resultList.replaceChildren();
    countEl.textContent = "";
    setStatus(message, true);
    return;
  }
  renderHits(payload);
}

function submitSearch(): void {
  void runSearch(queryInput.value).catch((error: unknown) => {
    setStatus(error instanceof Error ? error.message : "Search failed", true);
  });
}

searchForm.addEventListener("submit", (event) => {
  event.preventDefault();
  submitSearch();
});

extensionFilter.addEventListener("change", submitSearch);
syncQueueEmpty();
languageFilter.addEventListener("change", submitSearch);
setupTheme();

void fetch("/api/health")
  .then((response) => response.json())
  .then((health: Health) => {
    footerEl.textContent = `${health.records.toLocaleString()} records · ${health.db_path} · ${health.bind}`;
  })
  .catch(() => {
    footerEl.textContent = "Catalog database unavailable";
  });

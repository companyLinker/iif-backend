import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import {
  cleanCell,
  cleanDateCell,
  isDateLike,
  isEmptyCell,
  normId,
  normKey,
} from "./cellClean.js";
import { extractRecords } from "./uploadProcessing.js";

// Many systems export a *report* instead of a table: one row per metric
// ("Net Sales", "Tax", "DoorDash"...) and one column (or an AM/PM pair of
// columns) per day, with the store written in a few header lines. The upload
// pipeline stores flat rows (one per store and day), so such a report is turned
// into that shape here:
//
//   - a mapping PROFILE (plain data, learned from a sample of the report and a
//     sample of the wanted output) says which report rows make up each output
//     column, so the output has exactly the columns of the sample format;
//   - without a matching profile the report is simply transposed: every metric
//     becomes a column, exactly as written, so nothing is lost.
//
// Nothing in this file knows about a particular brand, store or report.

const HEAD_ROWS = 40;
const toNumber = (v) => {
  const c = cleanCell(v);
  return typeof c === "number" ? c : null;
};
const round2 = (n) => Number(n.toFixed(2));

// ─── Layout detection ──────────────────────────────────────────────────────────

// A day heading is a date ("08/05/2026", an Excel date) or text that carries
// one ("Monday (02/02/26)", "Mon 2/2").
const DATE_IN_TEXT = /(\d{4}[/.-]\d{1,2}[/.-]\d{1,2}|\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4})/;
function headerDate(cell) {
  if (isEmptyCell(cell)) return null;
  if (isDateLike(cell)) return cleanDateCell(cell);
  if (typeof cell === "string") {
    const m = DATE_IN_TEXT.exec(cell);
    if (m && isDateLike(m[1])) return cleanDateCell(m[1]);
  }
  return null;
}

// Finds the row holding the day headers (3+ dates side by side) and works out
// which columns belong to which day, where the metric names are, and what the
// header lines above say (store, week ending...). A day owns its own column and
// the empty-headed columns after it (AM/PM halves); a different heading such as
// "Weekly" or "Total" ends it and is never added into a day. Returns null for
// ordinary tables.
export function detectMetricsByDate(rows) {
  const limit = Math.min(rows.length, HEAD_ROWS);
  for (let r = 0; r < limit; r++) {
    const row = rows[r];
    if (!row) continue;

    const dateCols = [];
    let filledFromFirstDate = 0;
    let firstDate = -1;
    for (let c = 0; c < row.length; c++) {
      const date = headerDate(row[c]);
      if (date) {
        if (firstDate === -1) firstDate = c;
        dateCols.push({ c, date });
      }
      if (firstDate !== -1 && !isEmptyCell(row[c])) filledFromFirstDate++;
    }
    if (dateCols.length < 3 || dateCols.length / filledFromFirstDate < 0.7) continue;

    // the metric names: the column left of the days that is text on most rows
    let labelCol = -1;
    let bestHits = 0;
    for (let c = 0; c < firstDate; c++) {
      let hits = 0;
      for (let i = r + 1; i < Math.min(rows.length, r + 60); i++) {
        const v = rows[i]?.[c];
        if (typeof v === "string" && v.trim() !== "" && toNumber(v) === null) hits++;
      }
      if (hits > bestHits) {
        bestHits = hits;
        labelCol = c;
      }
    }
    if (labelCol === -1 || bestHits < 3) continue;

    const width = Math.max(row.length, ...rows.slice(r, r + 60).map((x) => x?.length ?? 0));
    const groups = dateCols.map(({ c, date }) => {
      let to = c;
      while (to + 1 < width && isEmptyCell(row[to + 1])) to++;
      return { date, from: c, to };
    });

    // header lines above the day row: "Label: | | value" pairs and the title
    const meta = {};
    let title = "";
    for (let i = 0; i < r; i++) {
      const cells = (rows[i] || []).filter((v) => !isEmptyCell(v));
      if (cells.length === 1 && !title) title = String(cells[0]).trim();
      if (cells.length === 2) meta[String(cells[0]).trim().replace(/:$/, "")] = String(cells[1]).trim();
    }

    return { dateRow: r, labelCol, groups, meta, title };
  }
  return null;
}

// Reads every metric row of a detected report: its label and one number per
// day (the AM and PM columns of a day are added together).
export function readMetricSeries(layout, rows) {
  const { dateRow, labelCol, groups } = layout;
  const metrics = [];
  const byKey = new Map();
  const seen = new Map();

  for (let i = dateRow + 1; i < rows.length; i++) {
    const row = rows[i];
    const label = row?.[labelCol];
    if (typeof label !== "string" || label.trim() === "") continue;

    const values = new Array(groups.length).fill(0);
    let numeric = false;
    for (let g = 0; g < groups.length; g++) {
      for (let c = groups[g].from; c <= groups[g].to; c++) {
        const n = toNumber(row[c]);
        if (n !== null) {
          values[g] += n;
          numeric = true;
        }
      }
      values[g] = round2(values[g]);
    }
    if (!numeric) continue; // a text-only row ("Shift Manager - Name")

    let key = normKey(label);
    const n = (seen.get(key) ?? 0) + 1;
    seen.set(key, n);
    if (n > 1) key = `${key}~${n}`;
    const metric = { label: label.trim(), key, values };
    metrics.push(metric);
    byKey.set(key, metric);
  }

  return {
    dates: groups.map((g) => g.date),
    metrics,
    byKey,
    meta: layout.meta,
    title: layout.title,
  };
}

// ─── Store identity ────────────────────────────────────────────────────────────

const STORE_META_KEYS = [
  "storenumber",
  "storeno",
  "storeid",
  "storecode",
  "store",
  "storelocation",
  "location",
  "unitnumber",
  "unit",
  "storename",
  "filename", // last: a store written in the report itself always wins
];

// A header line such as "4582 - Route 46, Fort Lee, NJ" or "4582" identifies a
// store: try the whole text first, then each number in it.
function resolveStore(value, idToName) {
  const text = String(value ?? "").trim();
  if (!text) return null;
  const candidates = [text, ...(text.match(/\d{3,}/g) || [])];
  for (const candidate of candidates) {
    const name = idToName.get(normId(candidate));
    if (name) return { value: text, id: candidate, name, resolved: true };
  }
  return { value: text, id: candidates[candidates.length > 1 ? 1 : 0], name: null, resolved: false };
}

function findStore(parsed, idToName, metaKey = null) {
  const wanted = metaKey ? [normKey(metaKey)] : STORE_META_KEYS;
  const entries = Object.entries(parsed.meta).map(([k, v]) => [normKey(k), k, v]);
  let fallback = null;
  for (const want of wanted) {
    for (const [norm, , value] of entries) {
      if (norm !== want) continue;
      const found = resolveStore(value, idToName);
      if (found?.resolved) return found;
      // a file name only names a store if it carries a store number ("IHOP 3176")
      if (norm === "filename" && !/\d{3,}/.test(String(value))) continue;
      fallback = fallback ?? found;
    }
  }
  return fallback;
}

export const stripExtension = (name) => String(name ?? "").replace(/\.[A-Za-z0-9]{1,5}$/, "").trim();

// The store of a report according to a profile's rule:
//  - "lookup" (default): a header line / file name that Store Data links to a store
//  - "text": the header line / file name IS the store name (the sample output is
//    named after it), optionally cut after the store number and re-cased
function storeFor(parsed, idToName, spec = {}) {
  if (spec.mode === "text") {
    const want = normKey(spec.metaKey);
    const entry = Object.entries(parsed.meta).find(([key]) => normKey(key) === want);
    let text = String(entry?.[1] ?? "").trim();
    if (!text) return null;
    if (spec.cutAfterNumber) {
      // the sample's store ended in its store number, so a name without one is not a store
      const m = /^(.*?\d{3,})/.exec(text);
      if (!m) return null;
      text = m[1].trim();
    } else {
      text = text.replace(/\s*\(\d+\)\s*$/, "").trim(); // "name (1)" copies
    }
    if (spec.transform === "lower") text = text.toLowerCase();
    else if (spec.transform === "upper") text = text.toUpperCase();
    return { value: entry[1], id: text, name: text, resolved: true, mode: "text" };
  }
  return findStore(parsed, idToName, spec.metaKey);
}

// ─── Profiles ──────────────────────────────────────────────────────────────────

const PROFILE_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), "profiles");
let bundledProfiles = null;

// Profiles shipped with the code (backend/profiles/*.json).
export function loadBundledProfiles() {
  if (bundledProfiles) return bundledProfiles;
  bundledProfiles = [];
  try {
    for (const file of fs.readdirSync(PROFILE_DIR)) {
      if (!file.endsWith(".json")) continue;
      try {
        bundledProfiles.push(JSON.parse(fs.readFileSync(path.join(PROFILE_DIR, file), "utf8")));
      } catch (err) {
        console.error(`Ignoring unreadable profile ${file}:`, err.message);
      }
    }
  } catch {
    // no profiles directory: nothing is bundled
  }
  return bundledProfiles;
}

const appliesTo = (profile, brand) =>
  (profile.brands || []).some((b) => b === "*" || normKey(b) === normKey(brand));

// The profile whose known metric names are best covered by this report.
export function matchProfile(parsed, profiles, brand) {
  let best = null;
  for (const profile of profiles) {
    if (profile.layout !== "metrics-by-date" || !appliesTo(profile, brand)) continue;
    const labels = profile.detect?.labels || [];
    if (labels.length === 0) continue;
    const hits = labels.filter((l) => parsed.byKey.has(l)).length;
    const coverage = hits / labels.length;
    if (coverage >= (profile.detect.minCoverage ?? 0.6) && (!best || coverage > best.coverage)) {
      best = { profile, coverage };
    }
  }
  return best;
}

// Builds the flat rows (one per day) a profile describes.
export function applyProfile(parsed, profile, idToName) {
  const store = storeFor(parsed, idToName, profile.store);
  const storeName = store?.name ?? store?.value ?? profile.store?.constant ?? null;
  const missing = new Set();

  const metric = (label) => {
    const dup = /^(.*)~(\d+)$/.exec(label);
    const m = parsed.byKey.get(dup ? `${normKey(dup[1])}~${dup[2]}` : normKey(label));
    if (!m) missing.add(label);
    return m;
  };

  const records = parsed.dates.map((date, j) => {
    const record = { StoreName: storeName, Date: date };
    for (const col of profile.columns) {
      if (col.blank) {
        record[col.name] = null;
      } else if (col.add?.length || col.subtract?.length) {
        let sum = 0;
        for (const label of col.add || []) sum += metric(label)?.values[j] ?? 0;
        for (const label of col.subtract || []) sum -= metric(label)?.values[j] ?? 0;
        if (col.negate) sum = -sum;
        const value = round2(sum);
        record[col.name] = value === 0 ? 0 : value; // never "-0"
      } else {
        record[col.name] = col.constant ?? 0;
      }
    }
    return record;
  });

  return { records, store, missingLabels: [...missing] };
}

// No profile: every metric becomes a column, named as it is written.
export function transposeReport(parsed, idToName) {
  const store = findStore(parsed, idToName);
  const storeName = store?.name ?? store?.value ?? null;

  const used = new Set(["StoreName", "Date"]);
  const columns = parsed.metrics.map((m) => {
    let name = m.label.replace(/^[-+=]\s+/, "").replace(/\s+/g, " ").replace(/\./g, "_").replace(/^\$+/, "");
    let unique = name;
    for (let n = 2; used.has(unique); n++) unique = `${name} ${n}`;
    used.add(unique);
    return { name: unique, metric: m };
  });

  const records = parsed.dates.map((date, j) => {
    const record = { StoreName: storeName, Date: date };
    for (const { name, metric } of columns) record[name] = metric.values[j];
    return record;
  });
  return { records, store };
}

// ─── Learning a profile from two sample files ──────────────────────────────────

const STOP_WORDS = new Set(["of", "and", "the", "a", "ea"]);
const tokens = (text) =>
  new Set(
    String(text)
      .toLowerCase()
      .split(/[^a-z0-9]+/)
      .filter((t) => t && !STOP_WORDS.has(t))
      .map((t) => (t.length > 3 && t.endsWith("s") ? t.slice(0, -1) : t)),
  );
const jaccard = (a, b) => {
  if (a.size === 0 || b.size === 0) return 0;
  let shared = 0;
  for (const t of a) if (b.has(t)) shared++;
  return shared / (a.size + b.size - shared);
};
const sharedTokens = (a, b) => [...a].filter((t) => b.has(t)).length;

const fits = (sum, target, k) => {
  const tol = 0.005 * (k + 1) + 1e-6;
  for (let d = 0; d < target.length; d++) if (Math.abs(sum[d] - target[d]) > tol) return false;
  return true;
};

// Finds the smallest set of report rows whose per-day total equals the wanted
// column on every day: sums first, then sums that equal the NEGATIVE of the
// column (an output that shows a deduction as a minus), then differences.
// Returns { solutions, negate }.
function solveColumn(target, rows) {
  const D = target.length;
  const n = rows.length;
  const sums = new Float64Array(D);
  const negated = Float64Array.from(target, (x) => -x);

  const additive = (goal, maxSize) => {
    const found = [];
    const test = (idx) => {
      sums.fill(0);
      for (const i of idx) {
        const v = rows[i].vec;
        for (let d = 0; d < D; d++) sums[d] += v[d];
      }
      if (fits(sums, goal, idx.length) && found.length < 40) found.push({ idx, signs: idx.map(() => 1) });
    };
    for (let a = 0; a < n; a++) test([a]);
    if (found.length || maxSize < 2) return found;
    for (let a = 0; a < n; a++) for (let b = a + 1; b < n; b++) test([a, b]);
    if (found.length || maxSize < 3) return found;
    for (let a = 0; a < n; a++)
      for (let b = a + 1; b < n; b++) for (let c = b + 1; c < n; c++) test([a, b, c]);
    if (found.length || maxSize < 4 || n > 70) return found;
    for (let a = 0; a < n; a++)
      for (let b = a + 1; b < n; b++)
        for (let c = b + 1; c < n; c++) for (let e = c + 1; e < n; e++) test([a, b, c, e]);
    return found;
  };

  const differences = () => {
    const found = [];
    const test = (idx, signs) => {
      sums.fill(0);
      for (let s = 0; s < idx.length; s++) {
        const v = rows[idx[s]].vec;
        for (let d = 0; d < D; d++) sums[d] += signs[s] * v[d];
      }
      if (fits(sums, target, idx.length) && found.length < 40) found.push({ idx, signs });
    };
    for (let a = 0; a < n; a++) for (let b = 0; b < n; b++) if (a !== b) test([a, b], [1, -1]);
    if (found.length) return found;
    for (let a = 0; a < n; a++)
      for (let b = a + 1; b < n; b++)
        for (let c = 0; c < n; c++)
          if (c !== a && c !== b) {
            test([a, b, c], [1, 1, -1]);
            test([c, a, b], [1, -1, -1]);
          }
    return found;
  };

  let solutions = additive(target, 4);
  if (solutions.length) return { solutions, negate: false };
  solutions = additive(negated, 3);
  if (solutions.length) return { solutions, negate: true };
  return { solutions: differences(), negate: false };
}

// When nothing matches on every day, accept a match that is exact on every day
// but ONE (at least 5 days compared, at least 4 of them non-zero): a single
// mistyped cell in a sample must not turn a whole column into zeros. Only a sum
// or difference of one or two report rows is tried, and the odd day is returned
// so it can be reported.
function solveTolerant(target, rows) {
  const D = target.length;
  if (D < 6) return { solutions: [], negate: false };
  const n = rows.length;
  const sums = new Float64Array(D);
  const negated = Float64Array.from(target, (x) => -x);

  const evaluate = (goal, idx, signs) => {
    sums.fill(0);
    for (let s = 0; s < idx.length; s++) {
      const v = rows[idx[s]].vec;
      for (let d = 0; d < D; d++) sums[d] += signs[s] * v[d];
    }
    const tol = 0.005 * (idx.length + 1) + 1e-6;
    const bad = [];
    let goodNonZero = 0;
    for (let d = 0; d < D; d++) {
      if (Math.abs(sums[d] - goal[d]) > tol) bad.push(d);
      else if (Math.abs(goal[d]) > 0.005) goodNonZero++;
    }
    return bad.length === 1 && goodNonZero >= 4 ? bad[0] : -1;
  };

  for (const [goal, negate] of [[target, false], [negated, true]]) {
    const found = [];
    const test = (idx, signs) => {
      const badDay = evaluate(goal, idx, signs);
      if (badDay !== -1 && found.length < 40) found.push({ idx, signs, badDay });
    };
    for (let a = 0; a < n; a++) test([a], [1]);
    for (let a = 0; a < n; a++) for (let b = a + 1; b < n; b++) test([a, b], [1, 1]);
    if (found.length) return { solutions: found, negate };
  }
  const found = [];
  for (let a = 0; a < n; a++)
    for (let b = 0; b < n; b++) {
      if (a === b) continue;
      const badDay = evaluate(target, [a, b], [1, -1]);
      if (badDay !== -1 && found.length < 40) found.push({ idx: [a, b], signs: [1, -1], badDay });
    }
  return { solutions: found, negate: false };
}

// Builds a profile from a sample of the report(s) and the matching sample of
// the output format. The two samples must share at least a few days.
//   sources    : [{ rows }]  one or more report files (more weeks = better)
//   targetRows : rows of the wanted output sheet (header + one row per store/day)
export function learnProfile({ sources, targetRows, brand, name, idToName = new Map() }) {
  const warnings = [];

  // 1. the report(s): every metric with a value per day, merged across files
  const dayValues = new Map(); // key -> Map(date -> value)
  const labels = new Map(); // key -> label
  const order = [];
  let meta = {};
  let title = "";
  let parsedFirst = null;
  for (const { rows, name: fileName } of sources) {
    const layout = detectMetricsByDate(rows);
    if (!layout) throw new Error("A source file is not a report with metrics down the rows and days across the columns");
    const parsed = readMetricSeries(layout, rows);
    parsedFirst = parsedFirst ?? parsed;
    if (!title) title = parsed.title;
    if (fileName && !parsed.meta["File name"]) parsed.meta["File name"] = stripExtension(fileName);
    if (Object.keys(meta).length === 0) meta = parsed.meta;
    for (const m of parsed.metrics) {
      if (!dayValues.has(m.key)) {
        dayValues.set(m.key, new Map());
        labels.set(m.key, m.label);
        order.push(m.key);
      }
      parsed.dates.forEach((d, j) => dayValues.get(m.key).set(d, m.values[j]));
    }
  }

  // 2. the output sample, read by the same parser an upload uses
  const target = extractRecords([{ sheetName: "target", rows: targetRows }], new Map(), idToName);
  if (target.records.length === 0) throw new Error("The sample output file has no readable rows (needs a store, a date and some columns)");
  const columns = target.detectedColumns.filter((c) => c !== "StoreName" && c !== "Date" && !c.startsWith("__EMPTY"));

  // 3. one store of the sample, and the days both samples cover
  const reportDates = new Set();
  for (const map of dayValues.values()) for (const d of map.keys()) reportDates.add(d);
  const byStore = new Map();
  for (const rec of target.records) {
    if (!byStore.has(rec.StoreName)) byStore.set(rec.StoreName, new Map());
    byStore.get(rec.StoreName).set(rec.Date, rec);
  }
  let targetStore = null;
  let dates = [];
  for (const [store, byDate] of byStore) {
    const shared = [...byDate.keys()].filter((d) => reportDates.has(d));
    if (shared.length > dates.length) {
      targetStore = store;
      dates = shared;
    }
  }
  if (dates.length < 3) {
    throw new Error(
      `The two samples share only ${dates.length} day(s); at least 3 are needed to work out the mapping. Use a report and an output that cover the same days.`,
    );
  }
  dates.sort();
  const records = dates.map((d) => byStore.get(targetStore).get(d));

  // 4. the report rows as vectors over those days
  const rows = order.map((key, pos) => ({
    key,
    pos,
    label: labels.get(key),
    // a label that appears twice in the report is referred to as "Label~2"
    ref: key.includes("~") ? `${labels.get(key)}~${key.split("~")[1]}` : labels.get(key),
    tokens: tokens(labels.get(key)),
    vec: Float64Array.from(dates, (d) => dayValues.get(key).get(d) ?? 0),
  }));
  const isZero = (v) => v.every((x) => Math.abs(x) < 0.005);
  const nonZero = rows.filter((r) => !isZero(r.vec));
  const zeroRows = rows.filter((r) => isZero(r.vec));

  // 5. each output column
  const profileColumns = [];
  const report = [];
  const used = new Set();
  const otherColumnKeys = new Set(columns.map((c) => normKey(c)));
  let lastPos = null; // where the previous column's report row sat
  const nearness = (r) => (lastPos === null ? 0 : Math.abs(r.pos - lastPos));
  for (const colName of columns) {
    const values = records.map((r) => r[colName]);
    const nameTokens = tokens(colName);

    if (values.every((v) => v === null || v === undefined || v === "")) {
      profileColumns.push({ name: colName, blank: true });
      report.push({ column: colName, status: "blank in the sample" });
      continue;
    }
    const vec = Float64Array.from(values, (v) => (typeof v === "number" ? v : 0));

    if (isZero(vec)) {
      // nothing to measure against: only a clearly best name match is believed
      const scored = rows
        .map((r) => ({ r, s: jaccard(nameTokens, r.tokens), shared: sharedTokens(nameTokens, r.tokens) }))
        .filter((x) => x.shared >= 1 && x.s >= 0.25)
        .sort((a, b) => b.s - a.s || nearness(a.r) - nearness(b.r));
      // a tie between rows with the very same name (a label repeated in two
      // sections) is settled by the neighbouring column: blocks keep their order
      const sameLabel = scored.length > 1 && normKey(scored[0].r.label) === normKey(scored[1].r.label);
      if (scored.length && scored[0].s >= 0.5 && (scored.length === 1 || scored[0].s > scored[1].s || sameLabel)) {
        profileColumns.push({ name: colName, add: [scored[0].r.ref] });
        used.add(scored[0].r.key);
        lastPos = scored[0].r.pos;
        report.push({ column: colName, status: "mapped by name only (always 0 in the sample)", add: [scored[0].r.ref] });
      } else {
        profileColumns.push({ name: colName, constant: 0 });
        report.push({
          column: colName,
          status: "always 0 in the sample - left at 0",
          candidates: scored.slice(0, 3).map((x) => x.r.ref),
        });
      }
      continue;
    }

    let { solutions, negate } = solveColumn(vec, nonZero);
    if (solutions.length === 0) ({ solutions, negate } = solveTolerant(vec, nonZero));
    if (solutions.length === 0) {
      profileColumns.push({ name: colName, constant: 0 });
      warnings.push(`Column "${colName}" could not be matched to any combination of report rows; it will be 0.`);
      report.push({ column: colName, status: "NOT MATCHED - left at 0" });
      continue;
    }

    // Several combinations can add up to the same numbers by coincidence. The
    // right one is the one whose rows are named like the column AND like each
    // other (the "InShop" and "Online" variants of one row), not an unrelated pair.
    const scored = solutions
      .map((s, order2) => {
        const rowTokens = s.idx.map((i) => nonZero[i].tokens);
        let cohesion = 0;
        if (rowTokens.length > 1) {
          let pairs = 0;
          for (let a = 0; a < rowTokens.length; a++)
            for (let b = a + 1; b < rowTokens.length; b++) {
              cohesion += jaccard(rowTokens[a], rowTokens[b]);
              pairs++;
            }
          cohesion /= pairs;
        }
        const nameScore = Math.max(...rowTokens.map((t) => jaccard(nameTokens, t)));
        return { ...s, score: nameScore + cohesion, order: order2 };
      })
      .sort(
        (a, b) =>
          b.score - a.score ||
          Math.min(...a.idx.map((i) => nearness(nonZero[i]))) - Math.min(...b.idx.map((i) => nearness(nonZero[i]))) ||
          a.order - b.order,
      );
    const best = scored[0];
    const chosen = best.idx.map((i) => nonZero[i]);

    // report rows that were all zero that week but are clearly the same kind of
    // row as the chosen ones (e.g. the "MOTO" variant of "InShop"/"Online")
    const extra = [];
    if (best.signs.every((s) => s === 1) && chosen.length >= 2) {
      for (const z of zeroRows) {
        if (otherColumnKeys.has(normKey(z.label))) continue;
        const close = chosen.filter((c) => jaccard(c.tokens, z.tokens) >= 0.5 && sharedTokens(c.tokens, z.tokens) >= 2).length;
        if (close >= 2) extra.push(z);
      }
    }

    const add = [];
    const subtract = [];
    best.idx.forEach((i, k) => (best.signs[k] === 1 ? add : subtract).push(nonZero[i].ref));
    for (const z of extra) add.push(z.ref);
    chosen.forEach((c) => used.add(c.key));
    lastPos = chosen[0].pos;
    // the odd day out, if the match was exact on every other day
    let oddDay = null;
    if (best.badDay !== undefined) {
      const expected = vec[best.badDay];
      const computed = best.idx.reduce((sum, i, k) => sum + best.signs[k] * nonZero[i].vec[best.badDay], 0) * (negate ? -1 : 1);
      oddDay = { date: dates[best.badDay], sample: expected, report: Number(computed.toFixed(2)) };
      warnings.push(
        `Column "${colName}" matches the report on every day except ${oddDay.date}: your sample shows ${oddDay.sample} but the report gives ${oddDay.report}. The mapping was kept; check that day in your sample.`,
      );
    }
    profileColumns.push({
      name: colName,
      add,
      ...(subtract.length ? { subtract } : {}),
      ...(negate ? { negate: true } : {}),
    });
    report.push({
      column: colName,
      negate,
      ...(oddDay ? { oddDay } : {}),
      status: oddDay ? `mapped (all days match except ${oddDay.date})` : scored.length > 1 && scored[1].score === best.score && scored[1].idx.length === best.idx.length
        ? "mapped (other rows give the same numbers - first one used)"
        : "mapped",
      add,
      subtract,
      alsoMatches: scored.slice(1, 4).map((s) => s.idx.map((i) => nonZero[i].ref).join(" + ")),
    });
  }

  // 6. where does the store name come from?
  const store = { metaKey: null, mode: null, resolved: false };
  const metaEntries = Object.entries(meta);
  // a) a header line / the file name that Store Data links to the sample's store
  lookup: for (const want of STORE_META_KEYS) {
    for (const [key, value] of metaEntries) {
      if (normKey(key) !== want) continue;
      const found = resolveStore(value, idToName);
      if (found?.resolved && found.name === targetStore) {
        Object.assign(store, { metaKey: key, mode: "lookup", resolved: true });
        break lookup;
      }
    }
  }
  // b) a header line / the file name that IS the store name: the sample output
  //    is named after it ("IHOP 3176.csv" -> "ihop 3176")
  if (!store.resolved) {
    const sample = String(targetStore).trim();
    text: for (const want of STORE_META_KEYS) {
      for (const [key, value] of metaEntries) {
        if (normKey(key) !== want) continue;
        const raw = String(value).trim();
        const cut = (/^(.*?\d{3,})/.exec(raw)?.[1] ?? raw).trim();
        const plain = raw.replace(/\s*\(\d+\)\s*$/, "").trim();
        for (const [candidate, cutAfterNumber] of [[cut, true], [plain, false]]) {
          const transform =
            candidate === sample ? "none"
              : candidate.toLowerCase() === sample ? "lower"
                : candidate.toUpperCase() === sample ? "upper"
                  : null;
          if (transform === null || (cutAfterNumber && cut !== raw && !/\d{3,}$/.test(cut))) continue;
          Object.assign(store, { metaKey: key, mode: "text", transform, cutAfterNumber, resolved: true });
          break text;
        }
      }
    }
  }
  if (!store.resolved) {
    for (const key of Object.keys(meta)) {
      if (STORE_META_KEYS.includes(normKey(key))) {
        store.metaKey = key;
        break;
      }
    }
    warnings.push(
      `Could not work out where the store "${targetStore}" comes from (the report header line "${store.metaKey ?? "none found"}" is not linked to it in Store Data and does not spell it). Add the store to Store Data, or name the sample after the report's store.`,
    );
  }

  const unused = nonZero.filter((r) => !used.has(r.key)).map((r) => r.label);

  const profile = {
    name,
    brands: [brand],
    layout: "metrics-by-date",
    version: 1,
    detect: { title: normKey(title), labels: order, minCoverage: 0.6 },
    store: {
      metaKey: store.metaKey,
      mode: store.mode ?? "lookup",
      ...(store.mode === "text" ? { transform: store.transform, cutAfterNumber: store.cutAfterNumber } : {}),
    },
    columns: profileColumns,
    learnedFrom: { dates, sampleStore: targetStore, createdAt: new Date().toISOString() },
  };

  return { profile, report: { dates, sampleStore: targetStore, columns: report, unusedReportRows: unused, store, warnings } };
}

import test from "node:test";
import assert from "node:assert/strict";
import fs from "fs";
import os from "os";
import path from "path";
import XLSX from "xlsx";
import { learnProfile, applyProfile, detectMetricsByDate, readMetricSeries } from "../reportConverter.js";
import { loadStoreIdMap, readUploadedFile } from "../uploadProcessing.js";
import { processUploadedFile } from "../uploadPipeline.js";

// Synthetic stand-in for a POS "weekly" CSV: day headings that carry the date
// ("Monday (02/02/26)"), a Weekly total column, section titles, a label that
// appears twice, negative numbers printed with a leading space, a BOM, and no
// store anywhere except the file name.
const DAYS = ["Monday (02/02/26)", "Tuesday (02/03/26)", "Wednesday (02/04/26)", "Thursday (02/05/26)", "Friday (02/06/26)", "Saturday (02/07/26)", "Sunday (02/08/26)"];
const num = (seed) => {
  let x = seed * 7919;
  return Array.from({ length: 7 }, () => {
    x = (x * 16807) % 2147483647;
    return Number((((x / 2147483647) * 900) + 50).toFixed(2));
  });
};
const money = (n) => (n < 0 ? ` ${n.toFixed(2)}` : n.toFixed(2));
const quote = (s) => (/[ ,]/.test(s) ? `"${s}"` : s);

function reportCsv(scale = 1) {
  const net = num(1).map((v) => v * scale);
  const third = num(2).map((v) => v / 10 * scale);
  const tax = num(3).map((v) => v / 12 * scale);
  const paidOut = num(4).map((v) => -Math.round(v / 20) * scale);
  const visa = num(5).map((v) => v * 3 * scale);
  const sections = [
    ["Financials"],
    ["Gross Receipts", ...num(6)],
    ["Donations", ...Array(7).fill(0)], // first "Donations" (a financial line)
    ["Net Sales", ...net],
    ["Tax", ...tax],
    ["Third Parties Net Sales", ...third],
    ["Tenders"],
    ["Cash", ...num(7)],
    ["Paid Out", ...paidOut],
    ["VISA", ...visa],
    ["Donations", ...Array(7).fill(0)], // second "Donations" (a tender line)
    ["Other Service Charge", ...Array(7).fill(0)],
    ["Guest Experience"],
    ["Guest Count", ...num(8).map((v) => Math.round(v / 3))],
  ];
  const lines = ["﻿," + DAYS.map((d) => `"${d}"`).join(",") + ",Weekly"];
  for (const [label, ...vals] of sections) {
    if (vals.length === 0) lines.push(`${quote(label)},,,,,,,,`);
    else lines.push([quote(label), ...vals.map(money), money(vals.reduce((a, b) => a + b, 0))].join(","));
  }
  return { csv: lines.join("\r\n") + "\r\n", net, third, tax, paidOut, visa };
}

// the wanted output: a deduction shown negative, Net Sales = third parties minus net, Paid Out flipped
function targetCsv(r, store = "ihop 3176") {
  const header = "Store,Day,Guest Count,Net Sales,Third Parties Net Sales,Tax,VISA,Donations,Other Service Charge,Paid Out,";
  const rows = r.net.map((n, i) => {
    const d = `2/${2 + i}/2026`;
    return [store, d, 100 + i, (r.third[i] - n).toFixed(2), (-r.third[i]).toFixed(2), (-r.tax[i]).toFixed(2), r.visa[i].toFixed(2), 0, 0, (-r.paidOut[i]).toFixed(2)].join(",");
  });
  return [header, ...rows].join("\r\n");
}

const tmp = () => fs.mkdtempSync(path.join(os.tmpdir(), "ihop-"));
const readRows = async (file, ext) => (await readUploadedFile(file, ext))[0].rows;

async function learned() {
  const dir = tmp();
  const r = reportCsv();
  const src = path.join(dir, "IHOP 3176.csv");
  const tgt = path.join(dir, "target.csv");
  fs.writeFileSync(src, r.csv);
  fs.writeFileSync(tgt, targetCsv(r));
  const result = learnProfile({
    sources: [{ rows: await readRows(src, "csv"), name: "IHOP 3176.csv" }],
    targetRows: await readRows(tgt, "csv"),
    brand: "Ihop",
    name: "ihop weekly",
    idToName: new Map(),
  });
  return { ...result, dir, r };
}

test("dates inside headings are read and the Weekly column stays out of every day", async () => {
  const dir = tmp();
  const r = reportCsv();
  fs.writeFileSync(path.join(dir, "a.csv"), r.csv);
  const rows = await readRows(path.join(dir, "a.csv"), "csv");
  const layout = detectMetricsByDate(rows);
  assert.ok(layout);
  assert.deepEqual(layout.groups.map((g) => g.date), ["02-02-2026", "02-03-2026", "02-04-2026", "02-05-2026", "02-06-2026", "02-07-2026", "02-08-2026"]);
  // each day owns exactly one column; "Weekly" (the 8th) belongs to nobody
  assert.ok(layout.groups.every((g) => g.from === g.to));
  const series = readMetricSeries(layout, rows);
  assert.equal(series.byKey.get("netsales").values[6], Number(r.net[6].toFixed(2)));
  assert.equal(series.byKey.get("paidout").values[0], r.paidOut[0]); // " -58.00" with a leading space
  assert.ok(series.byKey.has("donations~2")); // a repeated label is kept, as "~2"
  assert.equal(series.byKey.has("financials"), false); // section titles are not metrics
  fs.rmSync(dir, { recursive: true, force: true });
});

test("a profile learns negated columns, differences, repeated labels and a store named by the file", async () => {
  const { profile, report, dir } = await learned();
  const col = (n) => profile.columns.find((c) => c.name === n);

  assert.deepEqual(col("Tax"), { name: "Tax", add: ["Tax"], negate: true });
  assert.deepEqual(col("Third Parties Net Sales"), { name: "Third Parties Net Sales", add: ["Third Parties Net Sales"], negate: true });
  assert.deepEqual(col("Net Sales").add, ["Third Parties Net Sales"]);
  assert.deepEqual(col("Net Sales").subtract, ["Net Sales"]);
  assert.deepEqual(col("Paid Out"), { name: "Paid Out", add: ["Paid Out"], negate: true });
  assert.deepEqual(col("VISA").add, ["VISA"]);
  // both "Donations" rows are 0 in the sample; the one in the tender block is next to VISA
  assert.deepEqual(col("Donations").add, ["Donations~2"]);

  assert.deepEqual(
    { mode: profile.store.mode, metaKey: profile.store.metaKey, transform: profile.store.transform, cut: profile.store.cutAfterNumber },
    { mode: "text", metaKey: "File name", transform: "lower", cut: true },
  );
  assert.equal(report.store.resolved, true);
  fs.rmSync(dir, { recursive: true, force: true });
});

test("another store's report, named differently, converts with its own store name", async () => {
  const { profile, dir } = await learned();
  const other = reportCsv(1.7);
  const file = path.join(dir, "IHOP 4674 (1).csv"); // "(1)" = a browser's duplicate download
  fs.writeFileSync(file, other.csv);

  const stored = [];
  const summary = await processUploadedFile(
    { path: file, extension: "csv", name: "IHOP 4674 (1).csv" },
    { brand: "ihop", knownColumns: new Map(), idToName: new Map(), profiles: [profile] },
    async (r) => stored.push(...r),
  );
  assert.equal(summary.converted[0].mode, "profile");
  assert.equal(stored.length, 7);
  assert.equal(stored[0].StoreName, "ihop 4674");
  assert.equal(stored[0].Date, "02-02-2026");
  assert.equal(stored[0].Tax, -Number(other.tax[0].toFixed(2)));
  assert.equal(stored[0]["Net Sales"], Number((other.third[0] - other.net[0]).toFixed(2)));
  assert.equal(stored[0]["Paid Out"], -other.paidOut[0]);
  assert.equal(Object.is(stored[0].Donations, -0), false); // never "-0"
  assert.equal(stored[6].VISA, Number(other.visa[6].toFixed(2))); // the last day does not include Weekly
  fs.rmSync(dir, { recursive: true, force: true });
});

test("a store number shared by several brands is never guessed from Store Data", async () => {
  const storeData = {
    find: () => ({
      toArray: async () => [
        { NO: "3176", NAME: "#03176 - Lewis" },
        { NO: "3176", NAME: "POPEYES # 3176" },
        { NO: "3176", NAME: "PLK 3176" },
        { NO: "4582", NAME: "JJS001" },
      ],
    }),
  };
  const brand = { find: () => ({ limit() { return this; }, toArray: async () => [] }) };
  const map = await loadStoreIdMap(brand, storeData);
  assert.equal(map.has("3176"), false); // ambiguous: left out
  assert.equal(map.get("4582"), "JJS001"); // unique: used
});

test("a file name that names no store is not turned into one", async () => {
  const { profile, dir } = await learned();
  const file = path.join(dir, "export.csv");
  fs.writeFileSync(file, reportCsv().csv);
  const stored = [];
  const summary = await processUploadedFile(
    { path: file, extension: "csv", name: "export.csv" },
    { brand: "Ihop", knownColumns: new Map(), idToName: new Map(), profiles: [profile] },
    async (r) => stored.push(...r),
  );
  assert.equal(stored.length, 0);
  assert.match(summary.errors[0], /which store/);
  fs.rmSync(dir, { recursive: true, force: true });
});

test("the same report as .xlsx and .xls (real date and number cells) converts identically", async () => {
  const { profile, dir } = await learned();
  const base = (await readRows(path.join(dir, "IHOP 3176.csv"), "csv"));
  // as an Excel export would hold it: numbers as numbers, the heading text unchanged
  const rows = base.map((row, i) => (i === 0 ? row : row.map((v, c) => (c === 0 || v === null ? v : Number.isNaN(Number(String(v).trim())) ? v : Number(String(v).trim())))));
  const results = [];
  for (const [ext, bookType] of [["csv", null], ["xlsx", "xlsx"], ["xls", "biff8"]]) {
    let file = path.join(dir, "IHOP 3176.csv");
    if (bookType) {
      const wb = XLSX.utils.book_new();
      XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet(rows), "Sheet1");
      file = path.join(dir, `IHOP 3176.${ext}`);
      XLSX.writeFile(wb, file, { bookType });
    }
    const stored = [];
    await processUploadedFile({ path: file, extension: ext, name: path.basename(file) }, { brand: "Ihop", knownColumns: new Map(), idToName: new Map(), profiles: [profile] }, async (r) => stored.push(...r));
    results.push(stored);
  }
  assert.equal(results[0].length, 7);
  assert.deepEqual(results[1], results[0]);
  assert.deepEqual(results[2], results[0]);
  fs.rmSync(dir, { recursive: true, force: true });
});

test("ordinary tables load the same from CSV, XLSX and XLS, whatever the headers are", async () => {
  const dir = tmp();
  const header = ["Outlet", "Posting Day", "Net Receipts", "Tips"];
  const body = [];
  for (let s = 0; s < 3; s++) for (let d = 1; d <= 5; d++) body.push([`Place ${s}`, `9/${d}/2026`, s * 100 + d * 1.5, d]);
  const csvFile = path.join(dir, "t.csv");
  fs.writeFileSync(csvFile, [header, ...body].map((r) => r.join(",")).join("\n"));

  const files = [["csv", csvFile]];
  for (const [ext, bookType] of [["xlsx", "xlsx"], ["xls", "biff8"]]) {
    const wb = XLSX.utils.book_new();
    XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet([header, ...body]), "S");
    const f = path.join(dir, `t.${ext}`);
    XLSX.writeFile(wb, f, { bookType });
    files.push([ext, f]);
  }

  const out = [];
  for (const [ext, file] of files) {
    const stored = [];
    const summary = await processUploadedFile({ path: file, extension: ext, name: path.basename(file) }, { brand: "Any", knownColumns: new Map(), idToName: new Map(), profiles: [] }, async (r) => stored.push(...r));
    assert.equal(summary.skipped.missingStoreName + summary.skipped.missingOrInvalidDate, 0, ext);
    out.push(stored);
  }
  assert.equal(out[0].length, 15);
  assert.equal(out[0][0].StoreName, "Place 0");
  assert.equal(out[0][0].Date, "09-01-2026");
  assert.deepEqual(out[1], out[0]);
  assert.deepEqual(out[2], out[0]);
  fs.rmSync(dir, { recursive: true, force: true });
});

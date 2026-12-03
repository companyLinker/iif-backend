import test from "node:test";
import assert from "node:assert/strict";
import { AUDIT_FIELDS, auditedUpdate, hasChange, isAuditField, newDocumentAudit, sameValue, withoutAudit } from "../auditFields.js";
import { extractRecords, loadKnownColumns, storeRecords } from "../uploadProcessing.js";
import { ID_TIME, applyUpdate } from "./fakeUpdate.js";

function fakeCollection(initial = []) {
  const docs = initial.map((d, i) => ({ _id: `seed${i}`, ...d }));
  let nextId = 0;
  const matches = (doc, filter) =>
    Object.entries(filter).every(([k, cond]) =>
      k === "$or"
        ? cond.some((f) => matches(doc, f))
        : cond && typeof cond === "object" && "$in" in cond
          ? cond.$in.includes(doc[k])
          : doc[k] === cond,
    );
  return {
    docs,
    find(filter = {}) {
      let result = docs.filter((d) => matches(d, filter));
      return {
        limit(n) {
          result = result.slice(0, n);
          return this;
        },
        toArray: async () => result.map((d) => ({ ...d })),
      };
    },
    async insertMany(list) {
      for (const d of list) docs.push({ _id: `new${nextId++}`, ...d });
      return { insertedCount: list.length };
    },
    async bulkWrite(ops) {
      for (const { updateOne } of ops) applyUpdate(docs.find((d) => d._id === updateOne.filter._id), updateOne.update);
      return { modifiedCount: ops.length };
    },
  };
}

const sheet = (rows) => [{ sheetName: "Sheet1", rows }];
const records = (rows) => extractRecords(sheet(rows)).records;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

test("the audit fields are CreatedDate, ModifiedDate and RecordUpdated", () => {
  assert.deepEqual(AUDIT_FIELDS, ["CreatedDate", "ModifiedDate", "RecordUpdated"]);
  assert.ok(isAuditField("ModifiedDate"));
  assert.equal(isAuditField("Modified Date"), false);
  assert.deepEqual(withoutAudit({ A: 1, ModifiedDate: "x", RecordUpdated: true, CreatedDate: "y" }), { A: 1 });
});

test("a value only counts as changed when it really differs", () => {
  assert.equal(sameValue("5", 5), true);
  assert.equal(sameValue(null, undefined), true);
  assert.equal(sameValue(5.5, 5.51), false);
  const original = { A: 5, B: null, ModifiedDate: "old" };
  assert.equal(hasChange(original, { A: "5", B: undefined }), false); // same numbers, same nulls
  assert.equal(hasChange(original, { A: 6 }), true);
  assert.equal(hasChange(original, { NewColumn: 1 }), true); // a new column is a change
  assert.equal(hasChange(original, { ModifiedDate: "other", _id: "x" }), false); // audit/_id never count
});

test("an audited update sets the values literally and stamps the change", () => {
  const now = new Date("2026-12-03T15:00:00Z");
  const [stage] = auditedUpdate({ Sales: 10, Note: "$5 off", _id: "ignored", ModifiedDate: "ignored" }, now);
  assert.deepEqual(stage.$set.Sales, { $literal: 10 });
  assert.deepEqual(stage.$set.Note, { $literal: "$5 off" }); // never read as a field reference
  assert.equal("_id" in stage.$set, false);
  assert.equal(stage.$set.ModifiedDate, now);
  assert.equal(stage.$set.RecordUpdated, true);
  assert.deepEqual(stage.$set.CreatedDate, { $ifNull: ["$CreatedDate", { $toDate: "$_id" }] });

  // applied to a document: CreatedDate that exists is kept, a missing one is filled
  const kept = applyUpdate({ _id: "a", CreatedDate: new Date("2026-01-01"), Sales: 1 }, auditedUpdate({ Sales: 2 }, now));
  assert.deepEqual(kept.CreatedDate, new Date("2026-01-01"));
  assert.equal(kept.Sales, 2);
  const legacy = applyUpdate({ _id: "b", Sales: 1 }, auditedUpdate({ Sales: 2 }, now));
  assert.equal(legacy.CreatedDate, ID_TIME); // filled from the _id timestamp
  assert.equal(legacy.RecordUpdated, true);
});

test("a new record gets its audit fields right after _id: created = modified, not updated", async () => {
  const col = fakeCollection();
  const before = Date.now();
  await storeRecords(col, records([["StoreName", "Date", "Sales"], ["PLK 1", "11/01/2026", 100]]));
  const after = Date.now();
  const doc = col.docs[0];

  assert.deepEqual(Object.keys(doc).slice(0, 4), ["_id", "CreatedDate", "ModifiedDate", "RecordUpdated"]);
  assert.ok(doc.CreatedDate instanceof Date && doc.CreatedDate.getTime() >= before && doc.CreatedDate.getTime() <= after);
  assert.equal(doc.ModifiedDate.getTime(), doc.CreatedDate.getTime());
  assert.equal(doc.RecordUpdated, false);
  assert.equal(doc.Sales, 100); // the data itself is unchanged
});

test("uploading the same rows again changes nothing, not even the modified time", async () => {
  const col = fakeCollection();
  const rows = [["StoreName", "Date", "Sales"], ["PLK 1", "11/01/2026", 100], ["PLK 2", "11/01/2026", 200]];
  await storeRecords(col, records(rows));
  const snapshot = JSON.stringify(col.docs);
  await wait(15);
  const again = await storeRecords(col, records(rows));
  assert.equal(again.inserted, 0);
  assert.equal(again.updated, 0);
  assert.equal(JSON.stringify(col.docs), snapshot);
  assert.ok(col.docs.every((d) => d.RecordUpdated === false));
});

test("adding a column to an existing record is a modification", async () => {
  const col = fakeCollection();
  await storeRecords(col, records([["StoreName", "Date", "Sales"], ["PLK 1", "11/01/2026", 100]]));
  const created = col.docs[0].CreatedDate.getTime();
  await wait(15);

  const res = await storeRecords(col, records([["StoreName", "Date", "Sales", "Tips"], ["PLK 1", "11/01/2026", 100, 7]]));
  const doc = col.docs[0];
  assert.equal(res.inserted, 0);
  assert.equal(res.updated, 1);
  assert.equal(doc.Tips, 7);
  assert.equal(doc.RecordUpdated, true);
  assert.equal(doc.CreatedDate.getTime(), created); // creation time is never touched
  assert.ok(doc.ModifiedDate.getTime() > created);
});

test("a record from before these fields existed gets CreatedDate from its _id when first changed", async () => {
  const col = fakeCollection([{ StoreName: "PLK 9", Date: "11-01-2026", Sales: 1 }]); // no audit fields
  await storeRecords(col, records([["StoreName", "Date", "Sales", "Tips"], ["PLK 9", "11/01/2026", 1, 3]]));
  const doc = col.docs[0];
  assert.equal(doc.CreatedDate, ID_TIME);
  assert.equal(doc.RecordUpdated, true);
  assert.ok(doc.ModifiedDate instanceof Date);
});

test("a column called CreatedDate/ModifiedDate/RecordUpdated in a file cannot overwrite the audit fields", async () => {
  const rows = [["StoreName", "Date", "CreatedDate", "ModifiedDate", "RecordUpdated"], ["PLK 1", "11/01/2026", "from file", "from file", "from file"]];
  const out = extractRecords(sheet(rows));
  assert.deepEqual(Object.keys(out.records[0]), ["StoreName", "Date", "CreatedDate (file)", "ModifiedDate (file)", "RecordUpdated (file)"]);

  const col = fakeCollection();
  await storeRecords(col, out.records);
  const doc = col.docs[0];
  assert.ok(doc.CreatedDate instanceof Date);
  assert.equal(doc.RecordUpdated, false);
  assert.equal(doc["CreatedDate (file)"], "from file"); // the file's values are kept, under their own name

  // and even a record that carries the keys straight into storeRecords keeps the real audit values
  const col2 = fakeCollection();
  await storeRecords(col2, [{ StoreName: "PLK 2", Date: "11-01-2026", CreatedDate: "x", ModifiedDate: "y", RecordUpdated: "z" }]);
  assert.ok(col2.docs[0].CreatedDate instanceof Date);
  assert.equal(col2.docs[0].RecordUpdated, false);
});

test("a file's 'Created Date' column is never matched to the audit field", async () => {
  const col = fakeCollection([{ StoreName: "PLK 1", Date: "10-01-2026", Sales: 1, CreatedDate: new Date(), ModifiedDate: new Date(), RecordUpdated: false }]);
  const known = await loadKnownColumns(col);
  assert.equal(known.has("createddate"), false);
  const out = extractRecords(sheet([["StoreName", "Date", "Created Date"], ["PLK 2", "11/01/2026", "yesterday"]]), known);
  assert.deepEqual(Object.keys(out.records[0]), ["StoreName", "Date", "Created Date"]);
});

test("newDocumentAudit uses one moment for all three fields", () => {
  const now = new Date();
  assert.deepEqual(newDocumentAudit(now), { CreatedDate: now, ModifiedDate: now, RecordUpdated: false });
});

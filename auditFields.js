// Audit fields kept on every document of the brand collections:
//
//   CreatedDate    when the document was created (a real date-time)
//   ModifiedDate   when it last changed (starts equal to CreatedDate)
//   RecordUpdated  false for a document nobody has changed since it was created,
//                  true once a value has changed
//
// They describe the record, not the business data, so they are kept out of data
// reads unless asked for (the IIF mapping page counts columns, for example) and
// out of the undo/redo history (an undo is itself a change and gets a new
// ModifiedDate instead of restoring an old one).

export const AUDIT_FIELDS = ["CreatedDate", "ModifiedDate", "RecordUpdated"];
const AUDIT_SET = new Set(AUDIT_FIELDS);

export const isAuditField = (key) => AUDIT_SET.has(key);

export function withoutAudit(object) {
  const out = {};
  for (const key in object) if (!AUDIT_SET.has(key)) out[key] = object[key];
  return out;
}

// The audit fields of a document that is being created now (placed first, so
// they sit right after _id in the stored document).
export function newDocumentAudit(now = new Date()) {
  return { CreatedDate: now, ModifiedDate: now, RecordUpdated: false };
}

// Two values count as the same if they print the same ("5" and 5, null and
// missing): the same rule the change log already uses.
export const sameValue = (a, b) =>
  a === b || ((a === null || a === undefined) && (b === null || b === undefined)) || String(a) === String(b);

export const hasChange = (original, updates) =>
  Object.keys(updates).some((key) => !isAuditField(key) && key !== "_id" && !sameValue(original?.[key], updates[key]));

// An update that sets `fields` exactly as given AND records that the document
// changed. It is an aggregation-pipeline update so one write can also fill in
// CreatedDate for a document that predates these fields (from the time stored in
// its _id) without ever overwriting a CreatedDate that exists. Values go in as
// $literal, so text such as "$5" is never mistaken for a field reference.
export function auditedUpdate(fields, now = new Date()) {
  const set = {};
  for (const key of Object.keys(fields)) {
    if (isAuditField(key) || key === "_id") continue;
    set[key] = { $literal: fields[key] === undefined ? null : fields[key] };
  }
  set.CreatedDate = { $ifNull: ["$CreatedDate", { $toDate: "$_id" }] };
  set.ModifiedDate = now;
  set.RecordUpdated = true;
  return [{ $set: set }];
}

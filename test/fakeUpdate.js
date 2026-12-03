// Applies a MongoDB update to a plain object, for the in-memory stand-ins used in
// the tests: either { $set: {...} } or an aggregation-pipeline [{ $set: {...} }]
// as the audit-aware writes use ($literal values, and CreatedDate filled from the
// _id timestamp only when missing).
export const ID_TIME = new Date("2000-01-01T00:00:00.000Z"); // what $toDate:"$_id" stands for

const evaluate = (expr, doc) => {
  if (expr && typeof expr === "object" && !(expr instanceof Date)) {
    if ("$literal" in expr) return expr.$literal;
    if ("$ifNull" in expr) {
      const [field, fallback] = expr.$ifNull;
      const current = doc[String(field).replace(/^\$/, "")];
      return current === null || current === undefined ? evaluate(fallback, doc) : current;
    }
    if ("$toDate" in expr) return ID_TIME;
  }
  return expr;
};

export function applyUpdate(doc, update) {
  if (Array.isArray(update)) {
    for (const stage of update) {
      // evaluate against the document as it was before this stage
      const before = { ...doc };
      for (const [key, expr] of Object.entries(stage.$set)) doc[key] = evaluate(expr, before);
    }
  } else if (update.$set) {
    Object.assign(doc, update.$set);
  }
  return doc;
}

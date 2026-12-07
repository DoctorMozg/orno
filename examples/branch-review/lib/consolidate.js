// Deterministic consolidation: dedup, the two-signal Critical gate, blind
// cross-reference and question-review severity. Same inputs, same verdict.

export const LENSES = [
  "bugs",
  "security",
  "architecture",
  "performance",
  "maintainability",
  "over-engineering",
];

// Which Wave A lenses a blind role corroborates (review-branch's mapping).
export const BLIND_CORROBORATES = {
  production: ["bugs"],
  security: ["security"],
  ops: ["performance", "bugs"],
};

const CRITICAL_CONFIDENCE = 80;
const LOW_CONFIDENCE = 60;
// Lines of slack when matching findings that point at the same code.
const NEAR = 3;
const RANK = { Critical: 3, Optional: 2, Nit: 1, FYI: 0 };

// New-side line ranges of every hunk, per file: what "changed lines" means.
export function changedRanges(diff) {
  const ranges = {};
  let current = null;
  for (const line of diff.split("\n")) {
    const header = /^\+\+\+ b\/(.+)$/.exec(line);
    if (header) {
      current = header[1];
      ranges[current] ??= [];
      continue;
    }
    const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/.exec(line);
    if (hunk && current) {
      const start = Number(hunk[1]);
      const count = hunk[2] === undefined ? 1 : Number(hunk[2]);
      ranges[current].push([start, start + Math.max(count, 1) - 1]);
    }
  }
  return ranges;
}

export function parseAnchor(anchor) {
  const m = /^`?([^`\s:]+):(\d+)/.exec(anchor.trim());
  return m ? { file: m[1], line: Number(m[2]) } : null;
}

const onChangedLine = (ranges, { file, line }) =>
  (ranges[file] ?? []).some(([a, b]) => line >= a - NEAR && line <= b + NEAR);

const near = (row, file, line) =>
  row.file === file && line >= row.line_start - NEAR && line <= row.line_end + NEAR;

const overlaps = (row, f) =>
  row.file === f.file &&
  f.line_start <= row.line_end + NEAR &&
  f.line_end >= row.line_start - NEAR;

const longer = (a, b) => (b.length > a.length ? b : a);

function gate(row) {
  if (!row.proposed_critical) return row.proposed;
  return row.confidence >= CRITICAL_CONFIDENCE && row.replication_count >= 2
    ? "Critical"
    : "Optional";
}

// Wave A: merge findings that point at the same code. Distinct lenses on one
// row are independent signals for the gate.
function mergeLenses(lensResults) {
  const rows = [];
  const lowConfidence = [];
  for (const { lens, findings } of lensResults) {
    for (const f of findings) {
      const line_end = Math.max(f.line_end, f.line_start);
      if (f.confidence < LOW_CONFIDENCE) {
        lowConfidence.push({ lens, ...f, line_end });
        continue;
      }
      const row = rows.find((r) => overlaps(r, { ...f, line_end }));
      if (!row) {
        rows.push({
          file: f.file,
          line_start: f.line_start,
          line_end,
          proposed: f.severity,
          proposed_critical: f.severity === "Critical",
          confidence: f.confidence,
          tldr: f.tldr,
          description: f.description,
          suggested_fix: f.suggested_fix,
          lenses: [lens],
          corroborated_by: [],
          sources: ["wave_a"],
        });
        continue;
      }
      if (!row.lenses.includes(lens)) row.lenses.push(lens);
      if (RANK[f.severity] > RANK[row.proposed]) row.proposed = f.severity;
      row.proposed_critical ||= f.severity === "Critical";
      row.confidence = Math.max(row.confidence, f.confidence);
      row.line_start = Math.min(row.line_start, f.line_start);
      row.line_end = Math.max(row.line_end, line_end);
      row.tldr = longer(row.tldr, f.tldr);
      row.description = longer(row.description, f.description);
      row.suggested_fix = longer(row.suggested_fix, f.suggested_fix);
    }
  }
  for (const row of rows) {
    row.replication_count = row.lenses.length;
    // These two lenses pull in opposite directions (extract vs inline).
    row.contested =
      row.lenses.includes("maintainability") && row.lenses.includes("over-engineering");
    row.severity = gate(row);
    row.critical_by_wave_a = row.severity === "Critical";
  }
  return { rows, lowConfidence };
}

// Wave B: a match corroborates; an unmatched finding is a blind spot.
function crossReference(rows, blindResults) {
  const blindSpots = [];
  for (const { role, model, findings } of blindResults) {
    const by = `${role}@${model}`;
    for (const f of findings) {
      const matches = f.line > 0 ? rows.filter((r) => near(r, f.file, f.line)) : [];
      for (const row of matches) {
        if (!row.corroborated_by.includes(by)) row.corroborated_by.push(by);
        const counts = BLIND_CORROBORATES[role].some((l) => row.lenses.includes(l));
        // At most one boost per row, however many roles or models agree.
        if (counts && !row.tier_boosted) {
          row.tier_boosted = true;
          row.replication_count += 1;
        }
      }
      if (matches.length > 0) continue;
      const spot = blindSpots.find(
        (b) => b.file === f.file && b.line > 0 && f.line > 0 && Math.abs(b.line - f.line) <= NEAR,
      );
      // Reviewers pointing at the same lines may describe different problems,
      // so the first report keeps its own text and the others are listed.
      if (spot) {
        if (!spot.found_by.includes(by)) spot.found_by.push(by);
        if (f.title !== spot.title) spot.nearby.push({ by, title: f.title });
        continue;
      }
      blindSpots.push({
        ...f,
        found_by: [by],
        nearby: [],
        // No Wave A signal, so the two-signal gate cannot fire: never Critical.
        severity: f.line > 0 ? "Optional" : "FYI",
      });
    }
  }
  for (const row of rows) {
    if (!row.tier_boosted) continue;
    row.severity = gate(row);
    row.critical_by_wave_b = row.severity === "Critical" && !row.critical_by_wave_a;
  }
  return blindSpots;
}

// Question review is exempt from the two-signal gate, but needs evidence.
function questionFindings(rows, questions, grades, ranges) {
  const extra = [];
  for (const g of grades) {
    if (g.grade === "sound") continue;
    const q = questions.find((x) => x.id === g.id);
    const anchor = parseAnchor(g.location || q?.anchor || "");
    let severity = "Optional";
    if (!anchor || !onChangedLine(ranges, anchor)) severity = "FYI";
    else if (
      g.grade === "not optimal" &&
      g.cost.trim() &&
      /[\w./-]+:\d+/.test(g.better_alternative)
    )
      severity = "Critical";

    const row = anchor && rows.find((r) => near(r, anchor.file, anchor.line));
    if (row) {
      row.corroborated_by.push(`question_review ${g.id}`);
      if (severity === "Critical") row.severity = "Critical";
      g.finding = `merged into ${row.file}:${row.line_start}`;
      continue;
    }
    g.finding = `${severity}: ${g.tldr}`;
    extra.push({
      file: anchor?.file ?? "",
      line_start: anchor?.line ?? 0,
      line_end: anchor?.line ?? 0,
      severity,
      confidence: null,
      tldr: g.tldr,
      description: `${g.description}${g.better_alternative ? ` Better alternative: ${g.better_alternative}.` : ""}${g.cost ? ` Cost: ${g.cost}.` : ""}`,
      suggested_fix: g.suggested_fix,
      lenses: [],
      corroborated_by: [],
      sources: [`question_review ${g.id}`],
    });
  }
  return extra;
}

const blindAudit = (n) => ["unavailable", "degraded", "partial", "full"][n];

export function consolidate({ lensResults, blindResults, questionReview, diff }) {
  const ranges = changedRanges(diff);
  const returned = lensResults.filter((r) => r.ok);
  const { rows, lowConfidence } = mergeLenses(returned);
  const blindReturned = blindResults.filter((r) => r.ok);
  const blindSpots = crossReference(rows, blindReturned);
  const qr = questionReview;
  const qFindings =
    qr.status === "full" ? questionFindings(rows, qr.questions, qr.grades, ranges) : [];
  const findings = [...rows, ...qFindings].sort(
    (a, b) =>
      RANK[b.severity] - RANK[a.severity] ||
      a.file.localeCompare(b.file) ||
      a.line_start - b.line_start,
  );

  const rolesReturned = Object.keys(BLIND_CORROBORATES).filter((role) =>
    blindReturned.some((r) => r.role === role),
  ).length;
  const critical = findings.filter((f) => f.severity === "Critical").length;
  const complete =
    returned.length >= 4 && rolesReturned === 3 && qr.status === "full";
  const grades = qr.grades ?? [];
  const telemetry = {
    lenses_completed: returned.length,
    lenses_dropped: LENSES.length - returned.length,
    wave_b_completed: rolesReturned,
    blind_reviews: `${blindReturned.length}/${blindResults.length}`,
    blind_audit: blindAudit(rolesReturned),
    findings_after_dedup: rows.length,
    contested: rows.filter((r) => r.contested).length,
    critical_promoted: findings.filter((f) => f.severity === "Critical").length,
    critical_promoted_by_wave_b: rows.filter((r) => r.critical_by_wave_b).length,
    corroborated: rows.filter((r) => r.corroborated_by.length > 0).length,
    blind_spots: blindSpots.length,
    low_confidence: lowConfidence.length,
    questions: qr.questions?.length ?? 0,
    sound: grades.filter((g) => g.grade === "sound").length,
    unclear: grades.filter((g) => g.grade === "unclear").length,
    not_optimal: grades.filter((g) => g.grade === "not optimal").length,
    question_review: qr.status,
    path: returned.length >= 4 ? "multi-lens" : "degraded",
  };

  let verdict = "PASS";
  if (critical > 0) verdict = "FAIL";
  else if (!complete) verdict = "INCOMPLETE";
  return { verdict, findings, blindSpots, lowConfidence, telemetry, ranges };
}

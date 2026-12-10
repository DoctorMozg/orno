// Renders the consolidated review as the review-branch report, in Markdown.

const LANG = {
  py: ["python", "#"], rb: ["ruby", "#"], sh: ["bash", "#"], yml: ["yaml", "#"],
  yaml: ["yaml", "#"], toml: ["toml", "#"], rs: ["rust", "//"], go: ["go", "//"],
  js: ["javascript", "//"], mjs: ["javascript", "//"], jsx: ["javascript", "//"],
  ts: ["typescript", "//"], tsx: ["typescript", "//"], c: ["c", "//"],
  cc: ["cpp", "//"], cpp: ["cpp", "//"], h: ["c", "//"], java: ["java", "//"],
  sql: ["sql", "--"],
};
const SECTION_ORDER = ["Critical", "Nit", "Optional", "FYI"];
const MAX_SNIPPET_LINES = 12;

function snippet(sources, { file, line_start, line_end }) {
  const lines = sources[file];
  if (!lines || line_start < 1) return "";
  let from = Math.max(1, line_start - 3);
  let to = Math.min(lines.length, Math.max(line_end, line_start) + 3);
  if (to - from + 1 > MAX_SNIPPET_LINES) {
    from = Math.max(1, line_start - MAX_SNIPPET_LINES / 2);
    to = Math.min(lines.length, from + MAX_SNIPPET_LINES - 1);
  }
  const [lang, marker] = LANG[file.split(".").pop()] ?? ["", "#"];
  const body = lines.slice(from - 1, to).join("\n");
  return `- **Code**:\n  \`\`\`${lang}\n  ${marker} line ${line_start}\n${indent(body)}\n  \`\`\``;
}

const indent = (text) => text.split("\n").map((l) => `  ${l}`).join("\n");
const loc = (f) =>
  f.line_start > 0
    ? `${f.file}:${f.line_start}${f.line_end > f.line_start ? `-${f.line_end}` : ""}`
    : `${f.file || "unknown"}:line unknown`;

function finding(f, sources) {
  const parts = [
    `### ${f.severity}: ${f.tldr.split(" → ")[0]}`,
    "",
    `- **TL;DR**: ${f.tldr}`,
    `- **File**: \`${loc(f)}\``,
    snippet(sources, f),
    `- **Description**: ${f.description}`,
    `- **Suggested fix**: ${f.suggested_fix}`,
  ];
  if (f.lenses.length) parts.push(`- **Lenses**: ${f.lenses.join(", ")} (confidence ${f.confidence})`);
  if (f.contested) parts.push("- **Contested**: maintainability and over-engineering disagree");
  if (f.corroborated_by.length) parts.push(`- **Corroborated by**: ${f.corroborated_by.join(", ")}`);
  if (f.critical_by_wave_b) parts.push("- **Critical promoted by Wave B**: yes");
  if (f.sources[0].startsWith("question_review")) parts.push(`- **Source**: \`${f.sources[0]}\``);
  return parts.filter(Boolean).join("\n");
}

// Cuts at a word boundary so the TL;DR stays within 140 characters.
function clip(text, max) {
  if (text.length <= max) return text;
  const cut = text.slice(0, max - 1);
  return `${cut.slice(0, Math.max(cut.lastIndexOf(" "), max / 2))}…`;
}

function blindSpot(b, sources) {
  const f = { ...b, line_start: b.line, line_end: b.line };
  const fix = b.suggested_fix.split(/(?<=\.)\s/)[0];
  return [
    `### ${b.severity}: ${b.title}`,
    "",
    `- **TL;DR**: ${clip(`${b.title} → ${fix}`, 140)}`,
    `- **File**: \`${loc(f)}\``,
    snippet(sources, f),
    `- **Description**: ${b.description} Triggered when: ${b.triggering_condition} (component: ${b.component}).`,
    `- **Suggested fix**: ${b.suggested_fix}`,
    `- **Found by**: ${b.found_by.join(", ")}`,
    b.nearby.length
      ? `- **Also reported on these lines**: ${b.nearby.map((n) => `${n.title} (${n.by})`).join("; ")}`
      : "",
  ]
    .filter(Boolean)
    .join("\n");
}

function questions(qr) {
  const t = qr.telemetry;
  const head = `questions: ${t.questions}, sound: ${t.sound}, unclear: ${t.unclear}, not_optimal: ${t.not_optimal}, question_review: ${qr.status}`;
  const blocks = (qr.questions ?? []).map((q) => {
    const a = qr.answers?.find((x) => x.id === q.id);
    const g = qr.grades?.find((x) => x.id === q.id);
    return [
      `### ${q.id}: ${q.question}`,
      `- Anchor: \`${q.anchor}\``,
      `- Answer: ${a ? `${a.answer} (source: ${a.source}${a.inferred && a.inferred !== "no" ? `; inferred: ${a.inferred}` : ""})` : "unanswered"}`,
      `- Grade: ${g ? `${g.grade} — ${g.why}` : "ungraded"}`,
      `- Finding: ${g?.finding ?? "none"}`,
    ].join("\n");
  });
  return [head, ...blocks].join("\n\n");
}

function coverage(statuses) {
  return statuses
    .map((s) => `- ${s.name} (${s.model}): ${s.ok ? s.status : `FAILED — ${s.error}`}${s.coverage ? `, ${s.coverage}` : ""}${s.concerns ? ` — ${s.concerns}` : ""}`)
    .join("\n");
}

function usageTable(usage) {
  const rows = usage.map(
    (u) => `| ${u.name} | ${u.model} | ${u.input_tokens} | ${u.output_tokens} | ${u.cost_usd?.toFixed(4) ?? "—"} |`,
  );
  const sum = (k) => usage.reduce((n, u) => n + (u[k] ?? 0), 0);
  return [
    "| Call | Model | Input tokens | Output tokens | Cost (USD) |",
    "| --- | --- | ---: | ---: | ---: |",
    ...rows,
    `| **total** | | **${sum("input_tokens")}** | **${sum("output_tokens")}** | **${sum("cost_usd").toFixed(4)}** |`,
  ].join("\n");
}

function assessment({ verdict, findings }) {
  if (verdict === "FAIL") return "SIGNIFICANT ISSUES";
  // Missing reviewers mean missing findings, so nothing here can read as an approval.
  if (verdict === "INCOMPLETE") return "INCOMPLETE";
  return findings.some((f) => f.severity === "Optional" || f.severity === "Nit")
    ? "NEEDS WORK"
    : "LOOKS GOOD";
}

export function renderReport({ meta, result, sources, summary, statuses, questionReview, usage, reviewMode, blindModels }) {
  const t = result.telemetry;
  const counts = Object.fromEntries(
    SECTION_ORDER.map((s) => [s, result.findings.filter((f) => f.severity === s).length]),
  );
  const out = [
    `# Branch Review: ${meta.branch === "HEAD" ? meta.head_sha.slice(0, 12) : meta.branch}`,
    "",
    `**Branch**: ${meta.head_sha.slice(0, 12)} → ${meta.base_sha.slice(0, 12)}`,
    `**Commits**: ${meta.commits}`,
    `**Files Changed**: ${meta.files}`,
    `**Review mode**: ${reviewMode}`,
    `**Configured blind-review coverage**: ${blindModels.join(", ")} (${blindModels.length} model ${blindModels.length === 1 ? "family" : "families"} per role)`,
    "",
    "## What Is Being Implemented",
    "",
    summary || "No lens returned a summary.",
    "",
    "## Overall Assessment",
    "",
    `${assessment(result)} — ${counts.Critical} critical, ${counts.Nit} nit, ${counts.Optional} optional, ${counts.FYI} FYI, ${t.blind_spots} blind spots.`,
    "",
    "## Statistics",
    "",
    `- Commits: ${meta.commits}`,
    `- Files changed: ${meta.files}`,
    `- Additions: ${meta.additions}`,
    `- Deletions: ${meta.deletions}`,
    "",
    "## Lens Telemetry",
    "",
    ...Object.entries(t).map(([k, v]) => `- ${k}: ${v}`),
    "",
  ];

  if (result.findings.length) {
    out.push("## Findings Found", "");
    for (const sev of SECTION_ORDER)
      for (const f of result.findings.filter((x) => x.severity === sev)) out.push(finding(f, sources), "");
  }
  if (t.wave_b_completed > 0) {
    out.push("## Blind Spots", "");
    out.push(
      result.blindSpots.length
        ? result.blindSpots.map((b) => blindSpot(b, sources)).join("\n\n")
        : "blind_spots: 0 — the blind reviewers found nothing the lenses missed.",
      "",
    );
  }
  out.push("## Design Questions", "", questions({ ...questionReview, telemetry: t }), "");
  if (result.lowConfidence.length) {
    out.push("## Low confidence", "");
    for (const f of result.lowConfidence)
      out.push(`- FYI: (possible ${f.severity}, ${f.confidence}) \`${f.file}:${f.line_start}\` — ${f.tldr} [${f.lens}]`);
    out.push("");
  }
  out.push(
    "## Reviewer Coverage",
    "",
    coverage(statuses),
    "",
    "<details><summary>Token usage</summary>",
    "",
    usageTable(usage),
    "",
    "</details>",
    "",
    `VERDICT: ${result.verdict}`,
  );
  return out.join("\n");
}

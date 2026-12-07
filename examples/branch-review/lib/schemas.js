// Answer shapes. Every agent finishes through `Respond`, so run() never parses prose.
import { schema as s } from "orno";

const SEVERITY = s.enum(["Critical", "Nit", "Optional", "FYI"]);

// The five-field rule from review-branch is enforced here: a finding missing
// file, severity, tldr, description or suggested_fix fails validation.
export const LENS = s.object({
  status: s.enum(["DONE", "DONE_WITH_CONCERNS"]),
  concerns: s.string(),
  // What the change implements; the report quotes the architecture lens.
  summary: s.string(),
  // Paths opened with Read. The report compares them with the changed files,
  // so a lens that judged from the diff alone shows up as low coverage.
  files_read: s.array(s.string()),
  findings: s.array(
    s.object({
      file: s.string(),
      line_start: s.integer(),
      line_end: s.integer(),
      severity: SEVERITY,
      confidence: s.integer(),
      tldr: s.string(),
      description: s.string(),
      suggested_fix: s.string(),
    }),
  ),
});

// Blind reviewers rank nothing; the consolidator assigns severity.
export const BLIND = s.object({
  findings: s.array(
    s.object({
      file: s.string(),
      // 0 when the diff does not establish a line ("line unknown").
      line: s.integer(),
      title: s.string(),
      description: s.string(),
      triggering_condition: s.string(),
      component: s.string(),
      suggested_fix: s.string(),
    }),
  ),
});

export const QUESTIONS = s.object({
  questions: s.array(
    s.object({
      id: s.string(),
      anchor: s.string(),
      category: s.enum([
        "dependency",
        "abstraction",
        "data structure",
        "algorithm",
        "error handling",
        "concurrency",
        "repo pattern",
        "alternative",
      ]),
      question: s.string(),
      // The private key: never shown to the answerer.
      rubric: s.object({
        sound_answer_covers: s.string(),
        not_optimal_if: s.string(),
        alternative_in_mind: s.string(),
      }),
    }),
  ),
});

export const ANSWERS = s.object({
  answers: s.array(
    s.object({
      id: s.string(),
      answer: s.string(),
      source: s.string(),
      inferred: s.string(),
    }),
  ),
});

export const GRADES = s.object({
  grades: s.array(
    s.object({
      id: s.string(),
      grade: s.enum(["sound", "unclear", "not optimal"]),
      why: s.string(),
      // Empty strings on a sound grade.
      location: s.string(),
      tldr: s.string(),
      description: s.string(),
      better_alternative: s.string(),
      cost: s.string(),
      suggested_fix: s.string(),
    }),
  ),
});

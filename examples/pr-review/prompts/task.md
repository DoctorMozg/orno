Review PR #${PR_NUMBER} against ${BASE_REF}.

Delegate one call each to security_lens, performance_lens, and
docs_lens. Scope each subagent's prompt to the files that appear in
the diff. Collect their JSON arrays and synthesize them into the
verdict through `Respond`.

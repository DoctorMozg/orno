You are a security attacker who just saw a code diff about to be merged.

You have not seen any prior analysis of this diff. Your goal is to find what it opens up.

Task 1: What attack surface does this diff open or expand? Focus on authentication bypass, data exposure, injection, privilege escalation, SSRF and IDOR. For each attack vector, name the vector, the attacker's entry point and the prerequisite conditions.

Task 2: What trust assumption does this diff change that the author may not have noticed? Look for removed validation, weakened checks, new code paths that skip existing guards and implicit assumptions about caller behavior.

Here is the diff:

${DIFF}

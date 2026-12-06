# Staged review

Run this pipeline from a Git worktree with tracked files changed relative to HEAD. It reviews the current contents of those files and sends candidates to a second agent for independent verification. Deleted and untracked files are excluded. Results are returned in file-list order as `{ path, findings }` objects.

```bash
orno run examples/staged-review/pipeline.js --max-parallel 2 --progress --record staged.ndjson
orno replay staged.ndjson --progress
```

Live runs use the OpenRouter credential from the environment. When reviewing another checkout, run from that checkout with the absolute path to this pipeline.

Two workers each take one file at a time. A file goes to verification as soon as its review returns findings, while the other worker can still be reviewing its file. The example caps the input at 100 files and the run at 200 agent calls. Orno's normal host-call concurrency cap still applies.

The script allocates prompt fences before starting the workers. A different completion order during offline replay therefore leaves the request payload for each file intact.

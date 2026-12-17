---
options.max_iterations: integer = 20
options.interval: number = 60

---

Status file is only written when Copilot posts a non-PENDING review.
The loop polls until that happens (or max_iterations exhausted).
Only use in definition positions where HEAD does not move between poll iterations.

# @use github-discover-repo

# @sequence github-wait-copilot

```config
max-iterations: {{options.max_iterations}}
interval: {{options.interval}}
skip-if-exists: artifact://{loop_iter}/status
```

## @exec poll

```config
inputs.pr_number: content("artifact://pr-number.txt")
inputs.repo: content("artifact://repo.txt")
outputs.status?: artifact://{loop_iter}/status
timeout: 30
```

```run
output=$(gh_wait_copilot "{pr_number}" "{repo}"); if [ -n "$output" ]; then printf "%s\n" "$output" > "{status}"; fi
```


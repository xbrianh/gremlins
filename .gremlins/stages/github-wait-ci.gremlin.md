---
required-prompt: true
---

Wait for CI on a PR. If CI fails, hand the failure log to the agent for a
fix, push, and loop.  The fix stage is safe when there are no failures (the
prompt should emit a no-op), and push-fix guards against pushing an
already-pushed HEAD.

# @sequence github-wait-ci

```config
max-iterations: 3
skip-if-exists: artifact://{loop_iter}/done
```

## @exec ci-wait

```config
inputs.pr_url: content("artifact://pr-url.txt")
inputs.fix_head: content("artifact://fix-head")?
outputs.status?: artifact://{loop_iter}/status
outputs.done?: artifact://{loop_iter}/done
timeout: 1470
options.startup_grace_secs: 60
options.poll_interval: 30
```

```run
ci_wait "{pr_url}" "{fix_head}" "{done}" "{status}" {startup_grace_secs} {poll_interval}
```

## @sequence ci-failure-log

```config
skip-if-exists: artifact://{loop_iter}/done
```

### @exec

```config
inputs.pr_url: content("artifact://pr-url.txt")
outputs.ci_log?: artifact://{loop_iter}/ci_failure.txt
timeout: 120
```

```run
ci_failure_log "{pr_url}" "{ci_log}"
```

## @sequence fix

```config
skip-if-exists: artifact://{loop_iter}/done
```

### @agent

```config
inputs.failure_output: content("artifact://{loop_iter}/ci_failure.txt")?
prompt-files[]: {{prompt}}
```

## @sequence push-fix

```config
skip-if-exists: artifact://{loop_iter}/done
```

### @exec

```config
inputs.pr_branch: content("artifact://pr-branch.txt")
```

```run
ci_push_fix "{pr_branch}"
```

## @sequence capture-head

```config
skip-if-exists: artifact://fix-head
```

### @exec

```config
outputs.fix_head: artifact://fix-head
```

```run
set -o pipefail
git rev-parse HEAD | tr -d '\n' | tee "{fix_head}"
```


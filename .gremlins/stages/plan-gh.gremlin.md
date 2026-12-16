---
flatten-into-parent: true
required-prompt: true
---

# @sequence plan

```config
skip-if-exists: artifact://plan.md
```

## @agent

```config
inputs.instructions: artifact://instructions.txt?
inputs.base_ref: content("artifact://base_ref")
outputs.plan: artifact://plan.md
idle-timeout: 600
prompt-files[]: {{prompt}}
```

# @exec resolve-plan-source

```config
inputs.plan: artifact://plan.md
outputs.plan_issue_number?: artifact://plan-issue-number.txt
```

```run
gh_resolve_plan_source "{plan}" "{plan_issue_number}"
```

# @sequence publish-as-issue

```config
skip-if-exists: artifact://plan-issue-number.txt
```

## @exec

```config
inputs.plan: artifact://plan.md
outputs.plan_issue_number: artifact://plan-issue-number.txt
```

```run
gh_publish_issue "{plan}" > "{plan_issue_number}"
```

# @exec set-description

```config
inputs.plan: artifact://plan.md
outputs.description?: artifact://description.txt
```

```run
head -1 "{plan}" | sed 's/^#\+ *//' > "{description}"
```


---
flatten-into-parent: true
required-prompt: true
---

# @agent plan

```config
skip-if-exists: artifact://plan.md
inputs.instructions: artifact://instructions.md?
outputs.plan: artifact://plan.md
idle-timeout: 600
prompt-files[]: {{prompt}}
```

# @exec set-description

```config
inputs.plan: artifact://plan.md
outputs.description?: artifact://description.txt
```

```run
head -1 "{plan}" | sed 's/^#\+ *//' > "{description}"
```


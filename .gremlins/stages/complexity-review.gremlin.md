---
options.artifact_ns: string = ""
required-prompt: true
---

# @exec collect

```config
inputs.base_sha: content("artifact://base_sha")
outputs.report: artifact://{{options.artifact_ns}}complexity-report.md
outputs.tree: artifact://{{options.artifact_ns}}complexity-report.md.tree
outputs.dot: artifact://{{options.artifact_ns}}complexity-report.md.dot
outputs.adjacency: artifact://{{options.artifact_ns}}complexity-report.md.adjacency
timeout: 500
```

```run
cargo_modules_report "{base_sha}" "artifact://{{options.artifact_ns}}complexity-report.md" "{report}" "{tree}" "{dot}" "{adjacency}"
```

# @agent complexity-review

```config
inputs.plan: content("artifact://{{options.artifact_ns}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns}}diff.txt")
inputs.report: content("artifact://{{options.artifact_ns}}complexity-report.md")
outputs.filepath: artifact://{{options.artifact_ns}}complexity-review.md
prompt-files[]: {{prompt}}
```


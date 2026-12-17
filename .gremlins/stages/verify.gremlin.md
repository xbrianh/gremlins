---
options.artifact_ns: string = ""
options.cmds[]: string
options.max_iterations: integer = 3
options.timeout: integer = 900
required-prompt: true
---

# @sequence verify

```config
skip-if-exists: artifact://{{options.artifact_ns}}{loop_iter}/done
max-iterations: {{options.max_iterations}}
```

## @exec cmd

```config
outputs.verify_log?: artifact://{{options.artifact_ns}}{loop_iter}/verify_output.txt
outputs.done?: artifact://{{options.artifact_ns}}{loop_iter}/done
outputs.exec_exit_code: artifact://{{options.artifact_ns}}{loop_iter}/exec_exit_code
timeout: {{options.timeout}}
```

```run
(
{{options.cmds}}
) > "{verify_log}" 2>&1; rc=$?
printf '%d' "$rc" > "{exec_exit_code}"
if [ "$rc" -eq 0 ]; then printf 'done' > "{done}"; fi
true
```

## @agent fix

```config
skip-if-exists: artifact://{{options.artifact_ns}}{loop_iter}/done
inputs.verify_output: content("artifact://{{options.artifact_ns}}{loop_iter}/verify_output.txt")
prompt-files[]: {{prompt}}
```


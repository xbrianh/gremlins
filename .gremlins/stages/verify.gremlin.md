---
flatten-into-parent: true
required-options[]: cmds
required-prompt: true
---

# @sequence verify

```config
skip-if-exists: artifact://{loop_iter}/done
max-iterations: {{options.max_iterations | default(3)}}
```

## @exec cmd

```config
outputs.verify_log?: artifact://{loop_iter}/verify_output.txt
outputs.done?: artifact://{loop_iter}/done
outputs.exec_exit_code: artifact://{loop_iter}/exec_exit_code
timeout: {{options.timeout | default(900)}}
```

```run
(
{{options.cmds}}
) > "{verify_log}" 2>&1; rc=$?
printf '%d' "$rc" > "{exec_exit_code}"
if [ "$rc" -eq 0 ]; then printf 'done' > "{done}"; fi
true
```

## @sequence fix

```config
skip-if-exists: artifact://{loop_iter}/done
```

### @agent

```config
inputs.verify_output: content("artifact://{loop_iter}/verify_output.txt")
prompt-files[]: {{prompt}}
```


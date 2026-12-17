---
options.artifact_ns: string = ""
options.cmds[]: string
options.max_iterations: integer = 7
---

# @exec format

```config
timeout: 300
```

```run
make autoformat || true
```

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m 'format'
```

# @use verify

```config
options.artifact_ns: {{options.artifact_ns}}
options.cmds[]: {{options.cmds}}
options.max_iterations: {{options.max_iterations}}
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
prompt-files[]: verify_fix.md
```

# @exec commit

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m "fix checks"
```


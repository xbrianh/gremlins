---
flatten-into-parent: true
required-options[]: cmds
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
options.cmds[]: {{options.cmds}}
options.max_iterations: {{options.max_iterations | default(7)}}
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


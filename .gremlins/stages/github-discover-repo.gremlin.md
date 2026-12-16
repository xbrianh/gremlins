---

---

# @sequence github-discover-repo

```config
skip-if-exists: artifact://repo.txt
```

## @exec

```config
outputs.repo: artifact://repo.txt
```

```run
gh_discover_repo > "{repo}"
```


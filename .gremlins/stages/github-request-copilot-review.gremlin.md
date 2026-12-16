---

---

# @use

```config
definition: github-discover-repo
```

# @exec github-request-copilot-review

```config
inputs.pr_number: content("artifact://pr-number.txt")
inputs.repo: content("artifact://repo.txt")
```

```run
gh_request_reviewer "{pr_number}" "{repo}"
```


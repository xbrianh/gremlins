---

---

# @exec github-push-to-pr-branch

```config
inputs.branch: content("artifact://pr-branch.txt")
```

```run
git push origin HEAD:"{branch}"
```


## Description

<!-- Briefly describe what this PR does -->

## Type of Change

<!-- Mark the appropriate option with an "x" -->

- [ ] `feat` — New feature (new provider, new method, etc.)
- [ ] `fix` — Bug fix
- [ ] `docs` — Documentation only
- [ ] `refactor` — Code change that neither fixes nor adds
- [ ] `test` — Adding or updating tests
- [ ] `perf` — Performance improvement
- [ ] `chore` — Maintenance, dependencies, config
- [ ] `ci` — CI/CD configuration

## Provider

<!-- If this change affects a specific provider, mark it -->

- [ ] Firebase
- [ ] OneSignal
- [ ] Amazon SNS
- [ ] Pusher Beams
- [ ] Core (interface, factory, shared code)
- [ ] CI / Infrastructure

---

## ✅ PR Checklist

<!-- Go through the checklist below before requesting review -->

### Implementation

- [ ] My provider implements **only the 3-method interface** — no extra public methods
- [ ] All exported types and functions have **Go doc comments**
- [ ] The SDK client is **wrapped behind an interface** for testability
- [ ] The SDK constructor is a **package-level `var`** (overridable in tests)
- [ ] All subscriber state is **protected by `sync.RWMutex`**

### Testing

- [ ] Tests cover all required cases (see [CONTRIBUTING.md Step 4](CONTRIBUTING.md#step-4-write-tests))
- [ ] `go test -cover -count=1 ./...` passes and shows **100% coverage**
- [ ] `go vet ./...` produces **no warnings**
- [ ] No `//nolint` comments or skipped lints

### Registration & Docs

- [ ] My provider is registered in `push_notification.go`'s `init()` function
- [ ] The provider is added to the **supported providers table** in `README.md`

### Commit Message

The final commit message should follow Conventional Commits:

```
<type>(<scope>): <short description>
```

> **Tip:** See [CONTRIBUTING.md — Commit Message Convention](CONTRIBUTING.md#-commit-message-convention) for available types and scopes.

---

## Additional Notes

<!-- Any other information reviewers should know -->

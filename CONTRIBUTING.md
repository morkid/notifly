# Contributing to notifly

Thanks for your interest in contributing to **notifly**! 🎉

This library is designed to be **simple**, **lightweight**, and **fully tested**. Every contribution must preserve these principles.

> **All tests run entirely offline** — no real provider credentials or network connections are needed. Every provider is tested through mocks and fake HTTP transports so the test suite works anywhere, anytime.

---

## 🧠 Core Principles

| Principle | Why It Matters | Rule of Thumb |
|-----------|---------------|---------------|
| **🧩 Minimal interface** | Users learn it once, use it everywhere | The `PushNotificationInterface` must never change without a major version bump (current interface: `Provider`, `Initialize`, `AddSubscriber`, `SendNotification`) |
| **📦 Zero runtime bloat** | No unnecessary dependencies or features | If a feature can be done outside the library, it should be |
| **🧪 100% test coverage** | Confidence that every provider works correctly without real API credentials or network access | Every new provider must achieve 100% line coverage using only mocks and fake transports |
| **🔌 Provider-agnostic** | Same code works with any provider | Never expose provider-specific types in the public interface |
| **🔄 Thread-safe by default** | Safe for concurrent use in production | Every provider must use `sync.RWMutex` for subscriber management |
| **🔒 No CGO** | Pure Go builds on every platform without a C compiler | All dependencies must be pure Go; no `import "C"` or C libraries |

---

## 🚀 Adding a New Provider

The most common contribution is adding a new push notification provider. Here's the exact process.

### Step 1: Study the existing providers

Read these files to understand the patterns:

- [`push_notification.go`](push_notification.go) — The interface and factory
- [`push_notification_onesignal.go`](push_notification_onesignal.go) — Reference provider implementation
- [`push_notification_onesignal_test.go`](push_notification_onesignal_test.go) — Reference test patterns

### Step 2: Create your provider file

Create `push_notification_<name>.go` with these required parts:

#### a. Client interface (for testability)

```go
// <name>Client is the interface for <Name> API operations.
// This abstraction enables unit testing with mocks.
type <name>Client interface {
    Send(ctx context.Context, notification *<sdk>.Notification) error
}
```

> **Why?** Never depend on the real SDK client directly. Wrapping it in an interface lets you mock it in tests.

#### b. Real client wrapper

```go
// real<Name>Client wraps the SDK to implement <name>Client
type real<Name>Client struct {
    api *<sdk>.DefaultApiService
}

func (c *real<Name>Client) Send(ctx context.Context, notification *<sdk>.Notification) error {
    _, _, err := c.api.CreateNotification(ctx).Notification(*notification).Execute()
    return err
}
```

And make the constructor overridable for tests:

```go
var <name>NewClient = func(config Config) (<name>Client, error) {
    // validate config
    // create SDK client
    // return real<Name>Client{...}
}
```

> **Why a package-level var?** Tests override `onesignalNewClient` to inject a mock client without touching the real SDK. **Never hardcode the constructor call** — always make it a variable.

#### c. Provider struct

```go
type pushNotification<Name> struct {
    mu          sync.RWMutex
    client      <name>Client
    subscribers map[string]string
    initializer func(config Config) (<name>Client, error)
}

func New<Name>() PushNotificationInterface {
    return &pushNotification<Name>{
        subscribers: make(map[string]string),
        initializer: <name>NewClient,
    }
}
```

#### d. Interface methods

```go
func (p *pushNotification<Name>) Provider() string {
    return "<name>"
}

func (p *pushNotification<Name>) Initialize(config Config) (PushNotificationInterface, error) {
    client, apiKey, err := p.initializer(config)
    if err != nil {
        return nil, err
    }
    p.client = client
    // store any other config values needed
    return p, nil
}

func (p *pushNotification<Name>) AddSubscriber(name string, data any) error {
    token, ok := data.(string)
    if !ok {
        return fmt.Errorf("data must be a string (device token)")
    }
    p.mu.Lock()
    defer p.mu.Unlock()
    p.subscribers[name] = token
    return nil
}

func (p *pushNotification<Name>) SendNotification(subscribers []string, data PushNotificationData) error {
    if p.client == nil {
        return fmt.Errorf("<Name> client not initialized, call Initialize first")
    }
    if data.Body.Message == "" {
        return fmt.Errorf("notification body must contain a non-empty 'message' field")
    }
    message := data.Body.Message
    // ... build SDK-specific notification object
    for k, v := range data.Body.Data {
        // ... pass custom data to provider
    }
    // ... handle subscriber targeting vs broadcast
    // ... call p.client.Send(...)
}
```

#### e. Compile-time interface check

```go
var _ PushNotificationInterface = (*pushNotification<Name>)(nil)
```

### Step 3: Register the provider

Add to `push_notification.go`:

```go
func init() {
    RegisterProvider("firebase", NewFirebase)
    RegisterProvider("onesignal", NewOneSignal)
    RegisterProvider("<name>", New<Name>)   // ← add yours here
}
```

### Step 4: Write tests

Create `push_notification_<name>_test.go`. You **must** cover these scenarios:

| Test Case | What It Verifies |
|-----------|-----------------|
| `New<Name>` | Factory creates a valid instance with initialized subscribers and initializer |
| `Provider` | Returns the correct provider name string |
| `Initialize_MissingConfig` | Error when required config keys are missing |
| `Initialize_InitializerError` | Error from the SDK client constructor is propagated |
| `Initialize_Success` | Client, API key, and config values are stored correctly |
| `AddSubscriber_InvalidDataType` | Error when `data` is not a string |
| `AddSubscriber_Success` | Subscriber is stored and retrievable |
| `SendNotification_NotInitialized` | Error when `Initialize` was not called |
| `SendNotification_EmptyMessage` | Error when `Message` is empty |
| `SendNotification_MissingMessageField` | Error when `Message` is empty |
| `SendNotification_AllSubscribersUnknown` | No API call made when no subscribers match |
| `SendNotification_Success` | Correct notification object is sent via the client |
| `SendNotification_APICallError` | Error from the API call is wrapped and propagated |
| `SendNotification_Broadcast` | Broadcast (nil subscribers) works correctly |

**Use these test patterns:**

```go
// Mock client
type mock<Name>Client struct {
    mu               sync.Mutex
    sendFunc         func(ctx context.Context, notification *<sdk>.Notification) error
    lastNotification *<sdk>.Notification
}

func (m *mock<Name>Client) Send(ctx context.Context, notification *<sdk>.Notification) error {
    m.mu.Lock()
    defer m.mu.Unlock()
    m.lastNotification = notification
    if m.sendFunc != nil {
        return m.sendFunc(ctx, notification)
    }
    return nil
}
```

**To cover the real client instantiation code:**

Use a mock HTTP transport to exercise the real SDK constructor without hitting the actual API:

```go
func Test<Name>Initialize_RealClientInstantiation(t *testing.T) {
    mockTransport := &mockHTTPTransport{
        responseBody: `{"id": "test-id", "recipients": 1}`,
    }
    result, err := pn.Initialize(Config{
        "app_id":      "test-app",
        "api_key":     "test-key",
        "http_client": &http.Client{Transport: mockTransport},
    })
    // verify client is *real<Name>Client and works
}
```

> **Tip:** Add an `"http_client"` config key to your provider so tests can inject a custom HTTP client, same as OneSignal does.

### Step 5: Run the full test suite

```bash
go test -cover -count=1 ./...
```

Your new provider must not reduce the overall coverage below **100%**.

---

## ❌ What Not to Do

| ❌ Don't | ✅ Do Instead |
|----------|--------------|
| Add new public methods to `PushNotificationInterface` | Discuss in an issue first — this is a breaking change (current interface: `Provider`, `Initialize`, `AddSubscriber`, `SendNotification`) |
| Expose provider-specific types in public API | Keep everything behind the interface |
| Add external dependencies beyond the provider SDK | vet each dependency carefully — this is a library |
| Skip tests for "trivial" code paths | **Every** line must be covered |
| Use `interface{}` instead of `any` | Use `any` — it's the idiomatic Go 1.18+ alias for `interface{}` |
| Add global state or init-time side effects | Keep providers stateless until `Initialize()` |
| Introduce reflection | It hurts readability and testability |
| Use CGO or depend on C libraries | Breaks cross-compilation and portability — the library must build with `CGO_ENABLED=0` |
| Make the library opinionated about application structure | Notifly sends notifications, nothing more |

---

## 📋 Pull Request Checklist

Before submitting your PR, go through this checklist:

- [ ] My provider implements only the 4-method interface — no extra public methods (`Provider`, `Initialize`, `AddSubscriber`, `SendNotification`)
- [ ] All exported types and functions have Go doc comments
- [ ] The SDK client is wrapped behind an interface for testability
- [ ] The SDK constructor is a package-level `var` (overridable in tests)
- [ ] All subscriber state is protected by `sync.RWMutex`
- [ ] Tests cover all the cases listed in [Step 4](#step-4-write-tests)
- [ ] `go test -cover -count=1 ./...` passes and shows **100% coverage**
- [ ] `go vet ./...` produces no warnings
- [ ] No `//nolint` comments or skipped lints
- [ ] My provider is registered in `push_notification.go`'s `init()` function
- [ ] The provider is added to the supported providers table in `README.md`
- [ ] `CGO_ENABLED=0 go build ./...` succeeds with no errors

---

## 🧪 How Coverage Is Measured

We use Go's built-in coverage tool:

```bash
go test -coverprofile=coverage.out -covermode=atomic -count=1 ./...
go tool cover -func=coverage.out
```

Every function in `push_notification_<name>.go` must show **100.0%**. The CI pipeline will reject any PR that drops below that.

> **Covering the real SDK client constructor:** The constructor code (where you call the SDK's `NewClient()`) is not covered if tests always mock it. Use the `"http_client"` config trick (see OneSignal's implementation) to inject a mock HTTP transport and exercise the real constructor in one test.

---

## 🔍 Code Review Expectations

All PRs are reviewed for:

1. **No interface bloat** — does this change force users to write more code?
2. **No new public API surface** — unless absolutely necessary
3. **No leaked abstractions** — are SDK types hidden behind the interface?
4. **Thread safety** — is every subscriber access behind the mutex?
5. **Error wrapping** — are all errors wrapped with context using `fmt.Errorf("...: %w", err)`?
6. **Test quality** — do tests verify behavior, not just line execution?

---

## 📝 Commit Message Convention

This project follows **Conventional Commits** — a lightweight convention for commit messages.

### Format

```
<type>(<scope>): <description>
```

### Type

| Type       | When to Use                                | Example                                                       |
|------------|--------------------------------------------|---------------------------------------------------------------|
| `feat`     | A new feature (provider, method, etc.)     | `feat(pusher): add Pusher Beams provider`                  |
| `fix`      | A bug fix                                  | `fix(sns): fix deadlock in getOrCreateEndpoint`            |
| `docs`     | Documentation changes only                 | `docs: add contributing guide for conventional commits`    |
| `refactor` | Code change that neither fixes nor adds    | `refactor: rename package lib to notifly`                  |
| `test`     | Adding or updating tests                   | `test(firebase): add missing coverage for init error`      |
| `chore`    | Maintenance tasks, deps, config            | `chore: setup GitHub CI workflow`                          |
| `ci`       | CI/CD configuration changes               | `ci: enforce 100% coverage check`                          |
| `perf`     | Performance improvements                   | `perf: cache endpoint ARN to reduce API calls`             |

### Scope (optional)

The scope indicates which provider or area the change affects:

- `firebase`, `onesignal`, `sns`, `pusher` — for provider-specific changes
- `core` — for changes to the interface, factory, or shared code
- `ci` — for workflow changes

### Examples for this project

```
feat(sns): add Amazon SNS provider
   
fix(pusher): handle empty subscriber list without API call

docs: update README with Pusher Beams quick start

refactor(core): consolidate duplicate send loops in SNS provider

test(onesignal): verify error wrapping in SendNotification

ci: run tests and enforce 100% coverage on PR
```

### Why

- **Changelog generation**: Tools like `git-cliff` can auto-generate `CHANGELOG.md` from commit messages
- **Semantic versioning**: `feat` → minor bump, `fix` → patch bump, breaking changes → major bump
- **Git log readability**: `git log --oneline` becomes a clean changelog at a glance

---

## 💬 Questions?

Open an issue or start a discussion. Let's keep notifly simple, small, and 100% covered.

---

<div align="center">
  <sub>Built with Go · <a href="LICENSE">MIT License</a></sub>
</div>

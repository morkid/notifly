<div align="center">
  <h1>notifly</h1>
  <p><strong>Universal push notification library for Go</strong> — one interface, multiple providers.</p>
  <p>
    <a href="https://github.com/morkid/notifly/actions/workflows/ci.yml" title="Code Coverage"><img src="https://img.shields.io/badge/coverage-100%25-brightgreen" alt="100% coverage"></a>
    <a href="https://github.com/morkid/notifly/actions/workflows/ci.yml" title="Code Coverage"><img src="https://github.com/morkid/notifly/actions/workflows/ci.yml/badge.svg?label=test" alt="100% coverage"></a>
    <a href="https://github.com/morkid/notifly" title="Providers"><img src="https://img.shields.io/badge/providers-5-orange" alt="Firebase | OneSignal | SNS | Pusher | Knock"></a>
    <a href="https://pkg.go.dev/github.com/morkid/notifly"><img src="https://pkg.go.dev/badge/github.com/morkid/notifly.svg"></a>
  </p>
</div>

---

## Why notifly?

Most push notification libraries lock you into a single provider. **notifly** flips that: you write your notification logic once against a clean interface, and swap providers with a single string — no rewrites, no lock-in.

```go
// Firebase today...
notif := notifly.New("firebase")

// OneSignal tomorrow — same codebase, one word change
notif := notifly.New("onesignal")
```

## ✨ Features

- **🧩 Provider-agnostic** — Switch between Firebase, OneSignal, or any future provider without changing your application code
- **📋 Minimal interface** — Just four methods: `Provider`, `Initialize`, `AddSubscriber`, `SendNotification`
- **🔌 Extensible** — Register custom providers via `RegisterProvider()`
- **📡 Broadcast support** — Pass `nil` subscribers to send to all registered devices
- **🔄 Thread-safe** — Built with `sync.RWMutex` for concurrent subscriber management
- **✅ 100% test coverage** — Both providers fully covered

## 🚀 Quick Start

### Installation

```bash
go get github.com/morkid/notifly
```

### Firebase

```go
import "github.com/morkid/notifly"

notif := notifly.New("firebase")

notif, err := notif.Initialize(notifly.Config{
    "credentials_file": "/path/to/service-account-key.json",
})
if err != nil {
    log.Fatal(err)
}

notif.AddSubscriber("alice", "fcm-device-token-xxx")

err = notif.SendNotification([]string{"alice"}, notifly.PushNotificationData{
    Title: "Hello!",
    Body:  notifly.NotifBody{Message: "You have a new message."},
})
```

### OneSignal

```go
notif := notifly.New("onesignal")

notif, err := notif.Initialize(notifly.Config{
    "app_id":       "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    "rest_api_key": "os_xxxxxxxxxxxxxxxxxxxxxxxxx",
})
if err != nil {
    log.Fatal(err)
}

notif.AddSubscriber("bob", "onesignal-device-token-yyy")

err = notif.SendNotification([]string{"bob"}, notifly.PushNotificationData{
    Title: "Hello!",
    Body:  notifly.NotifBody{Message: "You have a new message."},
})
```

### Amazon SNS

```go
notif := notifly.New("sns")

notif, err := notif.Initialize(notifly.Config{
    "region":                   "us-east-1",
    "platform_application_arn": "arn:aws:sns:us-east-1:123456789012:app/GCM/my-app",
})
if err != nil {
    log.Fatal(err)
}

notif.AddSubscriber("carol", "fcm-device-token-zzz")

err = notif.SendNotification([]string{"carol"}, notifly.PushNotificationData{
    Title: "Hello!",
    Body:  notifly.NotifBody{Message: "You have a new message."},
})
```

> **Note:** SNS credentials are resolved via the [default AWS credential chain](https://docs.aws.amazon.com/sdk-for-go/v2/developer-guide/configuring-sdk.html) — environment variables, `~/.aws/credentials`, or IAM roles. No need to pass them in config.

### Pusher Beams

```go
notif := notifly.New("pusher")

notif, err := notif.Initialize(notifly.Config{
    "instance_id": "YOUR_INSTANCE_ID",
    "secret_key":  "YOUR_SECRET_KEY",
})
if err != nil {
    log.Fatal(err)
}

notif.AddSubscriber("dave", "interest-dave")

err = notif.SendNotification([]string{"dave"}, notifly.PushNotificationData{
    Title: "Hello!",
    Body:  notifly.NotifBody{Message: "You have a new message."},
})
```

### Knock

```go
notif := notifly.New("knock")

notif, err := notif.Initialize(notifly.Config{
    "api_key":      "sk-xxx",
    "workflow_key": "my-workflow-slug",
})
if err != nil {
    log.Fatal(err)
}

notif.AddSubscriber("eve", "user-id-456")

err = notif.SendNotification([]string{"eve"}, notifly.PushNotificationData{
    Title: "Hello!",
    Body:  notifly.NotifBody{Message: "You have a new message."},
})
```

> **Note:** Knock uses **workflows** — you define notification templates in the Knock dashboard, and notifly triggers them with recipient IDs and data payload.

### Broadcast to all subscribers

```go
// Pass nil or an empty slice to broadcast
err = notif.SendNotification(nil, notifly.PushNotificationData{
    Title: "System Update",
    Body:  notifly.NotifBody{Message: "Scheduled maintenance in 10 minutes."},
})
```

## 📖 The Interface

The library is built around a single, minimal contract:

```go
type PushNotificationInterface interface {
    Provider() string
    Initialize(config Config) (PushNotificationInterface, error)
    AddSubscriber(name string, data any) error
    SendNotification(subscribers []string, data PushNotificationData) error
}
```

| Method               | Purpose                                      |
| -------------------- | -------------------------------------------- |
| `Provider`         | Returns the provider name (e.g. "firebase")  |
| `Initialize`       | Set up the provider with credentials/config  |
| `AddSubscriber`    | Register a device by name and token          |
| `SendNotification` | Send a push to one, many, or all subscribers |

`PushNotificationData` carries the notification payload. The `Body` field uses `NotifBody`:

```go
type NotifBody struct {
    Message string         `json:"message"`
    Data    map[string]any `json:"data,omitempty"`
}

type PushNotificationData struct {
    Title string    `json:"title"`
    Body  NotifBody `json:"body"`
    Date  time.Time `json:"date"`
}
```

`NotifBody.Message` is required; `NotifBody.Data` is optional and can be nil.

## 🔌 Using an External Provider

Don't see your provider in the built-in list? Use any Go package that implements `PushNotificationInterface`:

```go
import (
    "github.com/morkid/notifly"
    "github.com/someone/myprovider"
)

notifly.RegisterProvider("myprovider", myprovider.New)
notif := notifly.New("myprovider")
```

That's it, no fork required. Built-in providers (Firebase, OneSignal, etc.) are pre-registered, but external ones are registered explicitly by you.

> Want to build your own provider? See [CONTRIBUTING.md](CONTRIBUTING.md) for the full guide.

## ✅ Supported Providers

| Provider     | Status | Go SDK      |
| ------------ | ------ | ----------- |
| Firebase     | ✅     | Official    |
| OneSignal    | ✅     | Official    |
| Amazon SNS   | ✅     | Official    |
| Pusher Beams | ✅     | Official    |
| Knock        | ✅     | Official    |
| Yours?       | ✨     | [PR welcome](CONTRIBUTING.md) |

> 💡 Want to help? PRs are welcome! Check [CONTRIBUTING.md](CONTRIBUTING.md) and feel free to submit a new provider.

## 🧪 Test Coverage

| Package     | Coverage       |
| ----------- | -------------- |
| `notifly` | **100%** |

---

<div align="center">
  <sub>Built with Go · <a href="LICENSE">MIT License</a></sub>
</div>

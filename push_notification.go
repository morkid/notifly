package notifly

import (
	"time"
)

// NotifBody represents the body content of a push notification.
// Message is required; Data is optional and can be nil or empty.
type NotifBody struct {
	Message string         `json:"message"`
	Data    map[string]any `json:"data,omitempty"`
}

// PushNotificationData represents the data for a push notification
type PushNotificationData struct {
	Title string    `json:"title" example:"Notification Title"`
	Body  NotifBody `json:"body"`
	Date  time.Time `json:"date" format:"date-time"`
}

// PushNotificationInterface is an interface for sending push notifications
// It can be implemented by different push notification services
type PushNotificationInterface interface {
	// Provider returns the provider name (e.g. "firebase", "onesignal", "sns", etc.)
	Provider() string
	// Initialize sets up the provider with the given configuration
	Initialize(config Config) (PushNotificationInterface, error)
	// AddSubscriber registers a new device with the provider
	AddSubscriber(name string, data any) error
	// SendNotification sends a push notification to the specified subscribers
	SendNotification(subscribers []string, data PushNotificationData) error
}

// Config generic notification configuration
type Config map[string]any

var providers = map[string]func() PushNotificationInterface{}

// RegisterProvider registers a new push notification provider
func RegisterProvider(name string, provider func() PushNotificationInterface) {
	providers[name] = provider
}

func init() {
	RegisterProvider("firebase", NewFirebase)
	RegisterProvider("onesignal", NewOneSignal)
	RegisterProvider("sns", NewSNS)
	RegisterProvider("pusher", NewPusher)
	RegisterProvider("knock", NewKnock)
}

// New creates a new push notification instance based on the provider
// Supported providers: "firebase", "onesignal"
func New(provider ...string) PushNotificationInterface {
	notificationProvider := "firebase"
	if len(provider) > 0 && provider[0] != "" {
		notificationProvider = provider[0]
	}

	var notif PushNotificationInterface

	if provider, exists := providers[notificationProvider]; exists {
		notif = provider()
	}

	return notif
}

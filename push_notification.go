package notifly

import (
	"time"
)

// PushNotificationData represents the data for a push notification
type PushNotificationData struct {
	Title string         `json:"title" example:"Notification Title"`
	Body  map[string]any `json:"body" swaggertype:"object,string" example:"key1:value1,key2:value2"`
	Date  time.Time      `json:"date" format:"date-time"`
}

// PushNotificationInterface is an interface for sending push notifications
// It can be implemented by different push notification services
type PushNotificationInterface interface {
	Initialize(config Config) (PushNotificationInterface, error)
	AddSubscriber(name string, data any) error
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

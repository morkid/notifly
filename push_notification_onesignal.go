package notifly

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	onesignal "github.com/OneSignal/onesignal-go-api"
)

// onesignalClient is the interface for OneSignal API operations.
// This abstraction enables unit testing with mocks.
type onesignalClient interface {
	Send(ctx context.Context, notification *onesignal.Notification) error
}

type onesignalInitializer func(config Config) (onesignalClient, string, error)

// realOneSignalClient wraps the OneSignal SDK to implement onesignalClient
type realOneSignalClient struct {
	api *onesignal.DefaultApiService
}

func (c *realOneSignalClient) Send(ctx context.Context, notification *onesignal.Notification) error {
	_, _, err := c.api.CreateNotification(ctx).Notification(*notification).Execute()
	return err
}

var onesignalNewClient = func(config Config) (onesignalClient, string, error) {
	appID, ok := config["app_id"].(string)
	if !ok || appID == "" {
		return nil, "", fmt.Errorf("'app_id' is required in config")
	}

	apiKey, ok := config["rest_api_key"].(string)
	if !ok || apiKey == "" {
		return nil, "", fmt.Errorf("'rest_api_key' is required in config")
	}

	cfg := onesignal.NewConfiguration()

	// Allow injecting a custom HTTP client for testing purposes
	if httpClient, ok := config["http_client"].(*http.Client); ok {
		cfg.HTTPClient = httpClient
	}

	client := onesignal.NewAPIClient(cfg)

	realClient := &realOneSignalClient{
		api: client.DefaultApi,
	}

	return realClient, apiKey, nil
}

// pushNotificationOneSignal represents a OneSignal push notification service
type pushNotificationOneSignal struct {
	mu          sync.RWMutex
	client      onesignalClient
	apiKey      string
	appID       string
	subscribers map[string]string // name -> external_user_id (same as name)
	initializer onesignalInitializer
}

// Provider returns the provider name for this implementation
func (p *pushNotificationOneSignal) Provider() string {
	return "onesignal"
}

// NewOneSignal creates a new pushNotificationOneSignal instance
func NewOneSignal() PushNotificationInterface {
	return &pushNotificationOneSignal{
		subscribers: make(map[string]string),
		initializer: onesignalNewClient,
	}
}

// Initialize initializes the OneSignal client with the provided configuration
func (p *pushNotificationOneSignal) Initialize(config Config) (PushNotificationInterface, error) {
	client, apiKey, err := p.initializer(config)
	if err != nil {
		return nil, err
	}

	appID, _ := config["app_id"].(string)

	p.client = client
	p.apiKey = apiKey
	p.appID = appID
	return p, nil
}

// AddSubscriber adds a new subscriber with the given name and device token
func (p *pushNotificationOneSignal) AddSubscriber(name string, data any) error {
	token, ok := data.(string)
	if !ok {
		return fmt.Errorf("data must be a string (device token)")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.subscribers[name] = token

	return nil
}

// SendNotification sends a notification to the specified subscribers
func (p *pushNotificationOneSignal) SendNotification(subscribers []string, data PushNotificationData) error {
	if p.client == nil {
		return fmt.Errorf("OneSignal client not initialized, call Initialize first")
	}

	if data.Body.Message == "" {
		return fmt.Errorf("notification body must contain a non-empty 'message' field")
	}

	message := data.Body.Message

	notification := onesignal.NewNotification(p.appID)
	notification.SetContents(onesignal.StringMap{En: &message})
	if data.Title != "" {
		notification.SetHeadings(onesignal.StringMap{En: &data.Title})
	}

	if len(data.Body.Data) > 0 {
		customData := make(map[string]any)
		for k, v := range data.Body.Data {
			customData[k] = v
		}
		notification.SetData(customData)
	}

	if len(subscribers) > 0 {
		p.mu.RLock()
		externalIDs := make([]string, 0, len(subscribers))
		for _, name := range subscribers {
			if _, exists := p.subscribers[name]; exists {
				externalIDs = append(externalIDs, name)
			}
		}
		p.mu.RUnlock()

		if len(externalIDs) == 0 {
			return nil
		}

		notification.SetIncludeExternalUserIds(externalIDs)
	}

	auth := context.WithValue(context.Background(), onesignal.AppAuth, p.apiKey)
	err := p.client.Send(auth, notification)
	if err != nil {
		return fmt.Errorf("failed to send OneSignal notification: %w", err)
	}

	return nil
}

var _ PushNotificationInterface = (*pushNotificationOneSignal)(nil)

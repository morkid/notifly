package notifly

import (
	"fmt"
	"sync"

	pushnotifications "github.com/pusher/push-notifications-go"
)

// pusherClient is the interface for Pusher Beams API operations.
// This abstraction enables unit testing with mocks.
type pusherClient interface {
	PublishToInterests(interests []string, request map[string]any) (string, error)
}

type pusherInitializer func(config Config) (pusherClient, error)

// realPusherClient wraps the Pusher Beams SDK to implement pusherClient
type realPusherClient struct {
	client pushnotifications.PushNotifications
}

func (c *realPusherClient) PublishToInterests(interests []string, request map[string]any) (string, error) {
	return c.client.PublishToInterests(interests, request)
}

// pusherSDKNew is overridable for testing
var pusherSDKNew = pushnotifications.New

var pusherNewClient = func(config Config) (pusherClient, error) {
	instanceID, ok := config["instance_id"].(string)
	if !ok || instanceID == "" {
		return nil, fmt.Errorf("'instance_id' is required in config")
	}

	secretKey, ok := config["secret_key"].(string)
	if !ok || secretKey == "" {
		return nil, fmt.Errorf("'secret_key' is required in config")
	}

	client, err := pusherSDKNew(instanceID, secretKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create Pusher Beams client: %w", err)
	}

	realClient := &realPusherClient{
		client: client,
	}

	return realClient, nil
}

// pushNotificationPusher represents a Pusher Beams push notification service
type pushNotificationPusher struct {
	mu          sync.RWMutex
	client      pusherClient
	instanceID  string
	subscribers map[string]string // name -> interest name (same as name)
	initializer pusherInitializer
}

// Provider returns the provider name for this implementation
func (p *pushNotificationPusher) Provider() string {
	return "pusher"
}

// NewPusher creates a new pushNotificationPusher instance
func NewPusher() PushNotificationInterface {
	return &pushNotificationPusher{
		subscribers: make(map[string]string),
		initializer: pusherNewClient,
	}
}

// Initialize initializes the Pusher Beams client with the provided configuration
func (p *pushNotificationPusher) Initialize(config Config) (PushNotificationInterface, error) {
	client, err := p.initializer(config)
	if err != nil {
		return nil, err
	}

	instanceID, _ := config["instance_id"].(string)

	p.client = client
	p.instanceID = instanceID
	return p, nil
}

// AddSubscriber adds a new subscriber with the given name and interest
func (p *pushNotificationPusher) AddSubscriber(name string, data any) error {
	interest, ok := data.(string)
	if !ok {
		return fmt.Errorf("data must be a string (interest name)")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.subscribers[name] = interest

	return nil
}

// SendNotification sends a notification to the specified subscribers via interests
func (p *pushNotificationPusher) SendNotification(subscribers []string, data PushNotificationData) error {
	if p.client == nil {
		return fmt.Errorf("Pusher Beams client not initialized, call Initialize first")
	}

	if data.Body.Message == "" {
		return fmt.Errorf("notification body must contain a non-empty 'message' field")
	}

	message := data.Body.Message

	// Build the FCM publish body
	bodyData := make(map[string]any)
	for k, v := range data.Body.Data {
		bodyData[k] = v
	}

	publishBody := map[string]any{
		"fcm": map[string]any{
			"notification": map[string]any{
				"title": data.Title,
				"body":  message,
			},
			"data": bodyData,
		},
	}

	// Collect target interest names under read lock, then release before sending
	p.mu.RLock()
	targetInterests := make([]string, 0)
	if len(subscribers) == 0 {
		// Broadcast: send to all known subscribers
		for name := range p.subscribers {
			targetInterests = append(targetInterests, name)
		}
	} else {
		for _, name := range subscribers {
			if _, exists := p.subscribers[name]; exists {
				targetInterests = append(targetInterests, name)
			}
		}
	}
	p.mu.RUnlock()

	if len(targetInterests) == 0 {
		return nil
	}

	publishID, err := p.client.PublishToInterests(targetInterests, publishBody)
	if err != nil {
		return fmt.Errorf("failed to send Pusher Beams notification: %w", err)
	}
	_ = publishID

	return nil
}

var _ PushNotificationInterface = (*pushNotificationPusher)(nil)

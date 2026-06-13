package notifly

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/messaging"
	"google.golang.org/api/option"
)

const broadcastTopic = "."

type fcmClient interface {
	Send(ctx context.Context, msg *messaging.Message) (string, error)
	SubscribeToTopic(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error)
	UnsubscribeFromTopic(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error)
}

type firebaseInitializer func(config Config) (fcmClient, error)

var firebaseNewApp = firebase.NewApp

func defaultFirebaseInit(config Config) (fcmClient, error) {
	var opt option.ClientOption

	if credMap, ok := config["credentials"].(map[string]any); ok {
		jsonBytes, err := json.Marshal(credMap)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal credentials: %w", err)
		}
		opt = option.WithAuthCredentialsJSON(option.ServiceAccount, jsonBytes)
	} else if credentialsFile, ok := config["credentials_file"].(string); ok {
		opt = option.WithAuthCredentialsFile(option.ServiceAccount, credentialsFile)
	} else {
		return nil, fmt.Errorf("either 'credentials' or 'credentials_file' is required in config")
	}

	app, err := firebaseNewApp(context.Background(), nil, opt)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize Firebase app: %w", err)
	}

	client, err := app.Messaging(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to initialize Firebase messaging client: %w", err)
	}

	return client, nil
}

// pushNotificationFirebase represents a Firebase push notification service
type pushNotificationFirebase struct {
	mu          sync.RWMutex
	client      fcmClient
	subscribers map[string]string
	initializer firebaseInitializer
}

// Provider returns the provider name for this implementation
func (p *pushNotificationFirebase) Provider() string {
	return "firebase"
}

// NewFirebase creates a new pushNotificationFirebase instance
func NewFirebase() PushNotificationInterface {
	return &pushNotificationFirebase{
		subscribers: make(map[string]string),
		initializer: defaultFirebaseInit,
	}
}

// Initialize initializes the Firebase client with the provided configuration
func (p *pushNotificationFirebase) Initialize(config Config) (PushNotificationInterface, error) {
	client, err := p.initializer(config)
	if err != nil {
		return nil, err
	}

	p.client = client
	return p, nil
}

// AddSubscriber adds a new subscriber with the given name and device token
func (p *pushNotificationFirebase) AddSubscriber(name string, data any) error {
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
func (p *pushNotificationFirebase) SendNotification(subscribers []string, data PushNotificationData) error {
	if p.client == nil {
		return fmt.Errorf("Firebase client not initialized, call Initialize first")
	}

	if data.Body.Message == "" {
		return fmt.Errorf("notification body must contain a non-empty 'message' field")
	}

	message := data.Body.Message

	bodyData := make(map[string]string, len(data.Body.Data))
	for k, v := range data.Body.Data {
		bodyData[k] = fmt.Sprintf("%v", v)
	}

	msg := &messaging.Message{
		Notification: &messaging.Notification{
			Title: data.Title,
			Body:  message,
		},
		Data: bodyData,
	}

	if len(subscribers) == 0 {
		msg.Condition = fmt.Sprintf("'%s' in topics", broadcastTopic)
		if _, err := p.client.Send(context.Background(), msg); err != nil {
			return fmt.Errorf("failed to broadcast notification: %w", err)
		}
		return nil
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	for _, name := range subscribers {
		token, ok := p.subscribers[name]
		if !ok {
			continue
		}

		msg.Token = token
		if _, err := p.client.Send(context.Background(), msg); err != nil {
			return fmt.Errorf("failed to send notification to %q: %w", name, err)
		}
	}

	return nil
}

// SubscribeToBroadcast subscribes a device token to the broadcast topic
func (p *pushNotificationFirebase) SubscribeToBroadcast(token string) error {
	if p.client == nil {
		return fmt.Errorf("Firebase client not initialized, call Initialize first")
	}
	_, err := p.client.SubscribeToTopic(context.Background(), []string{token}, broadcastTopic)
	if err != nil {
		return fmt.Errorf("failed to subscribe to broadcast: %w", err)
	}
	return nil
}

// UnsubscribeFromBroadcast unsubscribes a device token from the broadcast topic
func (p *pushNotificationFirebase) UnsubscribeFromBroadcast(token string) error {
	if p.client == nil {
		return fmt.Errorf("Firebase client not initialized, call Initialize first")
	}
	_, err := p.client.UnsubscribeFromTopic(context.Background(), []string{token}, broadcastTopic)
	if err != nil {
		return fmt.Errorf("failed to unsubscribe from broadcast: %w", err)
	}
	return nil
}



var _ PushNotificationInterface = (*pushNotificationFirebase)(nil)

var _ fcmClient = (*messaging.Client)(nil)

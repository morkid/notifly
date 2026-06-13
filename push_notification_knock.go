package notifly

import (
	"context"
	"fmt"
	"sync"

	"github.com/knocklabs/knock-go"
	"github.com/knocklabs/knock-go/option"
	"github.com/knocklabs/knock-go/shared"
)

// knockClient is the interface for Knock API operations.
// This abstraction enables unit testing with mocks.
type knockClient interface {
	Trigger(ctx context.Context, key string, body knock.WorkflowTriggerParams, opts ...option.RequestOption) (*knock.WorkflowTriggerResponse, error)
}

type knockInitializer func(config Config) (knockClient, error)

// realKnockClient wraps the Knock SDK to implement knockClient
type realKnockClient struct {
	client *knock.Client
}

func (c *realKnockClient) Trigger(ctx context.Context, key string, body knock.WorkflowTriggerParams, opts ...option.RequestOption) (*knock.WorkflowTriggerResponse, error) {
	return c.client.Workflows.Trigger(ctx, key, body, opts...)
}

var knockNewClient = func(config Config) (knockClient, error) {
	apiKey, ok := config["api_key"].(string)
	if !ok || apiKey == "" {
		return nil, fmt.Errorf("'api_key' is required in config")
	}

	workflowKey, ok := config["workflow_key"].(string)
	if !ok || workflowKey == "" {
		return nil, fmt.Errorf("'workflow_key' is required in config")
	}

	client := knock.NewClient(option.WithAPIKey(apiKey))

	realClient := &realKnockClient{
		client: client,
	}

	return realClient, nil
}

// pushNotificationKnock represents a Knock push notification service
type pushNotificationKnock struct {
	mu           sync.RWMutex
	client       knockClient
	workflowKey  string
	subscribers  map[string]string // name -> user ID
	initializer  knockInitializer
}

// Provider returns the provider name for this implementation
func (p *pushNotificationKnock) Provider() string {
	return "knock"
}

// NewKnock creates a new pushNotificationKnock instance
func NewKnock() PushNotificationInterface {
	return &pushNotificationKnock{
		subscribers: make(map[string]string),
		initializer: knockNewClient,
	}
}

// Initialize initializes the Knock client with the provided configuration
func (p *pushNotificationKnock) Initialize(config Config) (PushNotificationInterface, error) {
	client, err := p.initializer(config)
	if err != nil {
		return nil, err
	}

	workflowKey, _ := config["workflow_key"].(string)

	p.client = client
	p.workflowKey = workflowKey
	return p, nil
}

// AddSubscriber adds a new subscriber with the given name and user ID
func (p *pushNotificationKnock) AddSubscriber(name string, data any) error {
	userID, ok := data.(string)
	if !ok {
		return fmt.Errorf("data must be a string (user ID)")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.subscribers[name] = userID

	return nil
}

// SendNotification sends a notification to the specified subscribers
func (p *pushNotificationKnock) SendNotification(subscribers []string, data PushNotificationData) error {
	if p.client == nil {
		return fmt.Errorf("Knock client not initialized, call Initialize first")
	}

	if data.Body.Message == "" {
		return fmt.Errorf("notification body must contain a non-empty 'message' field")
	}

	message := data.Body.Message

	// Build the data payload for the workflow
	workflowData := make(map[string]any)
	for k, v := range data.Body.Data {
		workflowData[k] = v
	}
	if data.Title != "" {
		workflowData["title"] = data.Title
	}
	workflowData["message"] = message

	// Collect target recipient IDs under read lock, then release before sending
	p.mu.RLock()
	targetIDs := make([]string, 0)
	if len(subscribers) == 0 {
		// Broadcast: send to all known subscribers
		for _, userID := range p.subscribers {
			targetIDs = append(targetIDs, userID)
		}
	} else {
		for _, name := range subscribers {
			if userID, exists := p.subscribers[name]; exists {
				targetIDs = append(targetIDs, userID)
			}
		}
	}
	p.mu.RUnlock()

	if len(targetIDs) == 0 {
		return nil
	}

	// Build recipients list
	recipients := make([]knock.RecipientRequestUnionParam, len(targetIDs))
	for i, id := range targetIDs {
		recipients[i] = shared.UnionString(id)
	}

	params := knock.WorkflowTriggerParams{
		Recipients: knock.F(recipients),
		Data:       knock.F(workflowData),
	}

	_, err := p.client.Trigger(context.Background(), p.workflowKey, params)
	if err != nil {
		return fmt.Errorf("failed to send Knock notification: %w", err)
	}

	return nil
}

var _ PushNotificationInterface = (*pushNotificationKnock)(nil)

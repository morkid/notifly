package notifly

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
)

// snsClient is the interface for AWS SNS API operations.
// This abstraction enables unit testing with mocks.
type snsClient interface {
	CreatePlatformEndpoint(ctx context.Context, params *sns.CreatePlatformEndpointInput, optFns ...func(*sns.Options)) (*sns.CreatePlatformEndpointOutput, error)
	Publish(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error)
}

type snsInitializer func(config Config) (snsClient, error)

// realSNSClient wraps the AWS SNS SDK to implement snsClient
type realSNSClient struct {
	client *sns.Client
}

func (c *realSNSClient) CreatePlatformEndpoint(ctx context.Context, params *sns.CreatePlatformEndpointInput, optFns ...func(*sns.Options)) (*sns.CreatePlatformEndpointOutput, error) {
	return c.client.CreatePlatformEndpoint(ctx, params, optFns...)
}

func (c *realSNSClient) Publish(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error) {
	return c.client.Publish(ctx, params, optFns...)
}

var snsNewClient = func(config Config) (snsClient, error) {
	region, ok := config["region"].(string)
	if !ok || region == "" {
		return nil, fmt.Errorf("'region' is required in config")
	}

	platAppArn, ok := config["platform_application_arn"].(string)
	if !ok || platAppArn == "" {
		return nil, fmt.Errorf("'platform_application_arn' is required in config")
	}

	opts := sns.Options{
		Region: region,
	}

	// Allow injecting a custom HTTP client for testing purposes
	if httpClient, ok := config["http_client"].(*http.Client); ok {
		opts.HTTPClient = httpClient
	}

	client := sns.New(opts)

	realClient := &realSNSClient{
		client: client,
	}

	return realClient, nil
}

// pushNotificationSNS represents an Amazon SNS push notification service
type pushNotificationSNS struct {
	mu              sync.RWMutex
	client          snsClient
	platformAppArn  string
	subscribers     map[string]string            // name -> device token
	endpointARNs    map[string]string            // name -> cached endpoint ARN
	initializer     snsInitializer
}

// Provider returns the provider name for this implementation
func (p *pushNotificationSNS) Provider() string {
	return "sns"
}

// NewSNS creates a new pushNotificationSNS instance
func NewSNS() PushNotificationInterface {
	return &pushNotificationSNS{
		subscribers:  make(map[string]string),
		endpointARNs: make(map[string]string),
		initializer:  snsNewClient,
	}
}

// Initialize initializes the SNS client with the provided configuration
func (p *pushNotificationSNS) Initialize(config Config) (PushNotificationInterface, error) {
	client, err := p.initializer(config)
	if err != nil {
		return nil, err
	}

	platAppArn, _ := config["platform_application_arn"].(string)

	p.client = client
	p.platformAppArn = platAppArn
	return p, nil
}

// AddSubscriber adds a new subscriber with the given name and device token
func (p *pushNotificationSNS) AddSubscriber(name string, data any) error {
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
func (p *pushNotificationSNS) SendNotification(subscribers []string, data PushNotificationData) error {
	if p.client == nil {
		return fmt.Errorf("SNS client not initialized, call Initialize first")
	}

	if data.Body.Message == "" {
		return fmt.Errorf("notification body must contain a non-empty 'message' field")
	}

	message := data.Body.Message

	// Build the GCM payload (FCM format)
	gcmData := make(map[string]any)
	for k, v := range data.Body.Data {
		gcmData[k] = v
	}

	gcmPayload := map[string]any{
		"notification": map[string]any{
			"title": data.Title,
			"body":  message,
		},
		"data": gcmData,
	}

	gcmBytes, err := json.Marshal(gcmPayload)
	if err != nil {
		return fmt.Errorf("failed to marshal GCM payload: %w", err)
	}

	// SNS requires a JSON message with a "default" key for fallback
	msgBody := map[string]string{
		"default": message,
		"GCM":     string(gcmBytes),
	}

	msgBytes, _ := json.Marshal(msgBody)
	msgStr := string(msgBytes)

	ctx := context.Background()

	// Collect target subscriber names under read lock, then release before sending
	p.mu.RLock()
	targetNames := make([]string, 0)
	if len(subscribers) == 0 {
		// Broadcast: send to all known subscribers
		for name := range p.subscribers {
			targetNames = append(targetNames, name)
		}
	} else {
		for _, name := range subscribers {
			if _, exists := p.subscribers[name]; exists {
				targetNames = append(targetNames, name)
			}
		}
	}
	p.mu.RUnlock()

	if len(targetNames) == 0 {
		return nil
	}

	errPrefix := "failed to send notification"
	if len(subscribers) == 0 {
		errPrefix = "failed to send broadcast"
	}

	for _, name := range targetNames {
		if err := p.sendToSubscriber(ctx, name, msgStr); err != nil {
			return fmt.Errorf("%s to %q: %w", errPrefix, name, err)
		}
	}

	return nil
}

// sendToSubscriber publishes a message to a specific subscriber,
// creating the platform endpoint if it doesn't exist yet.
func (p *pushNotificationSNS) sendToSubscriber(ctx context.Context, name, message string) error {
	endpointARN, err := p.getOrCreateEndpoint(ctx, name)
	if err != nil {
		return err
	}

	_, err = p.client.Publish(ctx, &sns.PublishInput{
		TargetArn:        aws.String(endpointARN),
		Message:          aws.String(message),
		MessageStructure: aws.String("json"),
	})
	if err != nil {
		return fmt.Errorf("failed to publish: %w", err)
	}

	return nil
}

// getOrCreateEndpoint returns the platform endpoint ARN for a subscriber,
// creating it if it hasn't been cached yet.
func (p *pushNotificationSNS) getOrCreateEndpoint(ctx context.Context, name string) (string, error) {
	// Check cache first (read lock)
	p.mu.RLock()
	if arn, ok := p.endpointARNs[name]; ok {
		p.mu.RUnlock()
		return arn, nil
	}
	p.mu.RUnlock()

	// Not in cache, get the device token and create the endpoint
	p.mu.RLock()
	token, exists := p.subscribers[name]
	p.mu.RUnlock()
	if !exists {
		return "", fmt.Errorf("subscriber %q not found", name)
	}

	result, err := p.client.CreatePlatformEndpoint(ctx, &sns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(p.platformAppArn),
		Token:                  aws.String(token),
	})
	if err != nil {
		return "", fmt.Errorf("failed to create platform endpoint: %w", err)
	}

	endpointARN := *result.EndpointArn

	// Cache the endpoint ARN (write lock)
	p.mu.Lock()
	p.endpointARNs[name] = endpointARN
	p.mu.Unlock()

	return endpointARN, nil
}

var _ PushNotificationInterface = (*pushNotificationSNS)(nil)

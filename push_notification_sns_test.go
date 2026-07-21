package notifly

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sns"
)

// mockSNSClient implements snsClient for testing
type mockSNSClient struct {
	mu                         sync.Mutex
	createPlatformEndpointFunc func(ctx context.Context, params *sns.CreatePlatformEndpointInput, optFns ...func(*sns.Options)) (*sns.CreatePlatformEndpointOutput, error)
	publishFunc                func(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error)
	lastPublishInput           *sns.PublishInput
	createEndpointCalls        int
}

func (m *mockSNSClient) CreatePlatformEndpoint(ctx context.Context, params *sns.CreatePlatformEndpointInput, optFns ...func(*sns.Options)) (*sns.CreatePlatformEndpointOutput, error) {
	m.mu.Lock()
	m.createEndpointCalls++
	m.mu.Unlock()

	if m.createPlatformEndpointFunc != nil {
		return m.createPlatformEndpointFunc(ctx, params, optFns...)
	}
	return &sns.CreatePlatformEndpointOutput{
		EndpointArn: strPtr("arn:aws:sns:us-east-1:123456789:endpoint/GCM/test/" + *params.Token),
	}, nil
}

func (m *mockSNSClient) Publish(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastPublishInput = params

	if m.publishFunc != nil {
		return m.publishFunc(ctx, params, optFns...)
	}
	return &sns.PublishOutput{
		MessageId: strPtr("mock-msg-id"),
	}, nil
}

func strPtr(s string) *string { return &s }

func newTestSNS() *pushNotificationSNS {
	return &pushNotificationSNS{
		subscribers:  make(map[string]string),
		endpointARNs: make(map[string]string),
		initializer:  snsNewClient,
	}
}

func TestSNSProvider(t *testing.T) {
	pn := New("sns")
	if pn.Provider() != "sns" {
		t.Errorf("expected provider 'sns', got: %s", pn.Provider())
	}
}

func TestNewSNS(t *testing.T) {
	pn := New("sns").(*pushNotificationSNS)
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	if pn.subscribers == nil {
		t.Error("expected subscribers map to be initialized")
	}
	if pn.endpointARNs == nil {
		t.Error("expected endpointARNs map to be initialized")
	}
	if pn.initializer == nil {
		t.Error("expected initializer to be set")
	}
}

func TestSNSInitialize_MissingRegion(t *testing.T) {
	pn := newTestSNS()
	_, err := pn.Initialize(Config{})
	if err == nil {
		t.Fatal("expected error when 'region' is missing")
	}
}

func TestSNSInitialize_MissingPlatformAppArn(t *testing.T) {
	pn := newTestSNS()
	_, err := pn.Initialize(Config{"region": "us-east-1"})
	if err == nil {
		t.Fatal("expected error when 'platform_application_arn' is missing")
	}
}

func TestSNSInitialize_InitializerError(t *testing.T) {
	pn := newTestSNS()
	pn.initializer = func(config Config) (snsClient, error) {
		return nil, errors.New("simulated init error")
	}
	_, err := pn.Initialize(Config{
		"region":                   "us-east-1",
		"platform_application_arn": "arn:aws:sns:us-east-1:123:app/GCM/test",
	})
	if err == nil {
		t.Fatal("expected error from initializer")
	}
	if err.Error() != "simulated init error" {
		t.Errorf("expected 'simulated init error', got: %v", err)
	}
}

func TestSNSInitialize_Success(t *testing.T) {
	pn := newTestSNS()
	mockClient := &mockSNSClient{}
	pn.initializer = func(config Config) (snsClient, error) {
		region, _ := config["region"].(string)
		arn, _ := config["platform_application_arn"].(string)
		if region != "us-east-1" || arn != "arn:aws:sns:us-east-1:123:app/GCM/test" {
			return nil, errors.New("invalid config")
		}
		return mockClient, nil
	}

	result, err := pn.Initialize(Config{
		"region":                   "us-east-1",
		"platform_application_arn": "arn:aws:sns:us-east-1:123:app/GCM/test",
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result != pn {
		t.Error("expected Initialize to return the same instance")
	}
	if pn.client != mockClient {
		t.Error("expected client to be set correctly")
	}
	if pn.platformAppArn != "arn:aws:sns:us-east-1:123:app/GCM/test" {
		t.Errorf("expected platformAppArn to be set, got: %s", pn.platformAppArn)
	}
}

func TestSNSAddSubscriber_InvalidDataType(t *testing.T) {
	pn := newTestSNS()
	err := pn.AddSubscriber("user1", 12345)
	if err == nil {
		t.Fatal("expected error for non-string data")
	}
}

func TestSNSAddSubscriber_Success(t *testing.T) {
	pn := newTestSNS()
	err := pn.AddSubscriber("user1", "device-token-abc")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	pn.mu.RLock()
	token, ok := pn.subscribers["user1"]
	pn.mu.RUnlock()
	if !ok {
		t.Fatal("expected subscriber to be stored")
	}
	if token != "device-token-abc" {
		t.Errorf("expected 'device-token-abc', got: %s", token)
	}
}

func TestSNSSendNotification_NotInitialized(t *testing.T) {
	pn := newTestSNS()
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{})
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestSNSSendNotification_EmptyMessage(t *testing.T) {
	pn := newTestSNS()
	pn.client = &mockSNSClient{}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error for empty message")
	}
	if err.Error() != "notification body must contain a non-empty 'message' field" {
		t.Errorf("expected correct error message, got: %v", err)
	}
}

func TestSNSSendNotification_MissingMessageField(t *testing.T) {
	pn := newTestSNS()
	pn.client = &mockSNSClient{}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Data: map[string]any{"other": "value"}},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error for missing 'message' field")
	}
	if err.Error() != "notification body must contain a non-empty 'message' field" {
		t.Errorf("expected correct error message, got: %v", err)
	}
}

func TestSNSSendNotification_SkipUnknownSubscriber(t *testing.T) {
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	// Only unknown subscribers, no API call should be made
	err := pn.SendNotification([]string{"unknown_user"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for unknown subscriber, got: %v", err)
	}

	mockClient.mu.Lock()
	lastPublish := mockClient.lastPublishInput
	mockClient.mu.Unlock()

	if lastPublish != nil {
		t.Error("Publish should not have been called for unknown subscriber")
	}
}

func TestSNSSendNotification_Success(t *testing.T) {
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	if err := pn.AddSubscriber("user1", "device-token-xyz"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test Title",
		Body:  NotifBody{Message: "Hello World", Data: map[string]any{"key1": "value1"}},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	lastPublish := mockClient.lastPublishInput
	publishCalls := mockClient.createEndpointCalls
	mockClient.mu.Unlock()

	if lastPublish == nil {
		t.Fatal("expected Publish to be called")
	}
	if lastPublish.TargetArn == nil {
		t.Fatal("expected TargetArn to be set")
	}
	if *lastPublish.TargetArn != "arn:aws:sns:us-east-1:123456789:endpoint/GCM/test/device-token-xyz" {
		t.Errorf("unexpected TargetArn: %s", *lastPublish.TargetArn)
	}
	if lastPublish.MessageStructure == nil || *lastPublish.MessageStructure != "json" {
		t.Error("expected MessageStructure to be 'json'")
	}
	if lastPublish.Message == nil || *lastPublish.Message == "" {
		t.Error("expected Message to be set")
	}
	if publishCalls != 1 {
		t.Errorf("expected 1 CreatePlatformEndpoint call, got: %d", publishCalls)
	}

	// Second send should use cached endpoint ARN
	err = pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Second",
		Body:  NotifBody{Message: "Again"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error on second send, got: %v", err)
	}

	mockClient.mu.Lock()
	publishCalls = mockClient.createEndpointCalls
	mockClient.mu.Unlock()

	if publishCalls != 1 {
		t.Errorf("expected CreatePlatformEndpoint to be cached (still 1 call), got: %d", publishCalls)
	}
}

func TestSNSSendNotification_CreateEndpointError(t *testing.T) {
	mockClient := &mockSNSClient{
		createPlatformEndpointFunc: func(ctx context.Context, params *sns.CreatePlatformEndpointInput, optFns ...func(*sns.Options)) (*sns.CreatePlatformEndpointOutput, error) {
			return nil, errors.New("endpoint creation failed")
		},
	}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	if err := pn.AddSubscriber("user1", "token-abc"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from endpoint creation")
	}
}

func TestSNSSendNotification_PublishError(t *testing.T) {
	mockClient := &mockSNSClient{
		publishFunc: func(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error) {
			return nil, errors.New("publish failed")
		},
	}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	if err := pn.AddSubscriber("user1", "token-abc"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from publish")
	}
}

func TestSNSSendNotification_Broadcast(t *testing.T) {
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	_ = pn.AddSubscriber("user1", "token-abc")
	_ = pn.AddSubscriber("user2", "token-def")

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Broadcast Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	lastPublish := mockClient.lastPublishInput
	publishCalls := mockClient.createEndpointCalls
	mockClient.mu.Unlock()

	if lastPublish == nil {
		t.Fatal("expected Publish to be called for broadcast")
	}
	// Should have created endpoints for both subscribers
	if publishCalls != 2 {
		t.Errorf("expected 2 CreatePlatformEndpoint calls for broadcast, got: %d", publishCalls)
	}
}

func TestSNSSendNotification_BroadcastNoSubscribers(t *testing.T) {
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	// Broadcast with no subscribers, should be a no-op
	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for empty broadcast, got: %v", err)
	}

	mockClient.mu.Lock()
	lastPublish := mockClient.lastPublishInput
	mockClient.mu.Unlock()

	if lastPublish != nil {
		t.Error("Publish should not have been called for empty broadcast")
	}
}

func TestSNSSendNotification_BroadcastPublishError(t *testing.T) {
	publishCount := 0
	mockClient := &mockSNSClient{
		publishFunc: func(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error) {
			publishCount++
			if publishCount == 2 {
				return nil, errors.New("publish failed on second")
			}
			return &sns.PublishOutput{MessageId: strPtr("msg-id")}, nil
		},
	}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	_ = pn.AddSubscriber("user1", "token-abc")
	_ = pn.AddSubscriber("user2", "token-def")
	_ = pn.AddSubscriber("user3", "token-ghi")

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from broadcast publish")
	}
}

func TestNewSNS_DefaultProvider(t *testing.T) {
	pn := New()
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationFirebase)
	if !ok {
		t.Error("expected default provider to be Firebase")
	}
}

func TestNewSNS_WithProvider(t *testing.T) {
	pn := New("sns")
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationSNS)
	if !ok {
		t.Error("expected provider to be SNS")
	}
}

func TestSNSInitialize_RealClientInstantiation(t *testing.T) {
	// Test that snsNewClient properly creates a realSNSClient
	pn := newTestSNS()
	pn.initializer = snsNewClient

	result, err := pn.Initialize(Config{
		"region":                   "us-east-1",
		"platform_application_arn": "arn:aws:sns:us-east-1:123:app/GCM/test",
		"http_client":              &http.Client{Transport: &mockHTTPTransport{responseBody: "{}"}},
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result != pn {
		t.Error("expected Initialize to return the same instance")
	}
	if pn.client == nil {
		t.Fatal("expected client to be non-nil")
	}
	if pn.platformAppArn != "arn:aws:sns:us-east-1:123:app/GCM/test" {
		t.Errorf("expected platformAppArn to be set, got: %s", pn.platformAppArn)
	}

	// Verify the real client works by checking its type
	_, ok := pn.client.(*realSNSClient)
	if !ok {
		t.Fatal("expected client to be *realSNSClient")
	}
}

func TestSNSInitialize_RegionOnly(t *testing.T) {
	// Test that region alone passes the initializer check
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.initializer = func(config Config) (snsClient, error) {
		region, _ := config["region"].(string)
		if region != "ap-southeast-1" {
			return nil, errors.New("wrong region")
		}
		return mockClient, nil
	}

	_, err := pn.Initialize(Config{
		"region":                   "ap-southeast-1",
		"platform_application_arn": "arn:aws:sns:ap-southeast-1:123:app/GCM/test",
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestSNS_getOrCreateEndpoint_SubscriberNotFound(t *testing.T) {
	// Directly test the getOrCreateEndpoint branch where the subscriber
	// doesn't exist in the map (safety check for race conditions)
	pn := newTestSNS()
	pn.client = &mockSNSClient{}
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	_, err := pn.getOrCreateEndpoint(context.Background(), "nonexistent")
	if err == nil {
		t.Fatal("expected error when subscriber not found")
	}
	if err.Error() != `subscriber "nonexistent" not found` {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestSNS_getOrCreateEndpoint_NotFound_Direct(t *testing.T) {
	// Directly test getOrCreateEndpoint with a name not in subscribers map
	pn := newTestSNS()
	pn.client = &mockSNSClient{}
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	_, err := pn.getOrCreateEndpoint(context.Background(), "nonexistent")
	if err == nil {
		t.Fatal("expected error when subscriber not found")
	}
	if err.Error() != `subscriber "nonexistent" not found` {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestRealSNSClient_CreatePlatformEndpoint(t *testing.T) {
	// SNS uses awsAwsquery (XML) protocol
	mockTransport := &mockHTTPTransport{
		responseBody: `<CreatePlatformEndpointResponse>
	<CreatePlatformEndpointResult>
		<EndpointArn>arn:aws:sns:us-east-1:123:endpoint/GCM/test/token-abc</EndpointArn>
	</CreatePlatformEndpointResult>
	<ResponseMetadata>
		<RequestId>test-request-id</RequestId>
	</ResponseMetadata>
</CreatePlatformEndpointResponse>`,
	}
	client := sns.New(sns.Options{
		Region:     "us-east-1",
		HTTPClient: &http.Client{Transport: mockTransport},
	})

	realClient := &realSNSClient{client: client}

	result, err := realClient.CreatePlatformEndpoint(context.Background(), &sns.CreatePlatformEndpointInput{
		PlatformApplicationArn: strPtr("arn:aws:sns:us-east-1:123:app/GCM/test"),
		Token:                  strPtr("test-token"),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result == nil || result.EndpointArn == nil {
		t.Fatal("expected non-nil result with EndpointArn")
	}
	if *result.EndpointArn != "arn:aws:sns:us-east-1:123:endpoint/GCM/test/token-abc" {
		t.Errorf("unexpected EndpointArn: %s", *result.EndpointArn)
	}
}

func TestRealSNSClient_Publish(t *testing.T) {
	// SNS uses awsAwsquery (XML) protocol
	mockTransport := &mockHTTPTransport{
		responseBody: `<PublishResponse>
	<PublishResult>
		<MessageId>test-msg-id-123</MessageId>
	</PublishResult>
	<ResponseMetadata>
		<RequestId>test-request-id</RequestId>
	</ResponseMetadata>
</PublishResponse>`,
	}
	client := sns.New(sns.Options{
		Region:     "us-east-1",
		HTTPClient: &http.Client{Transport: mockTransport},
	})

	realClient := &realSNSClient{client: client}

	result, err := realClient.Publish(context.Background(), &sns.PublishInput{
		TargetArn:        strPtr("arn:aws:sns:us-east-1:123:endpoint/GCM/test/endpoint"),
		Message:          strPtr(`{"default": "test"}`),
		MessageStructure: strPtr("json"),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result == nil || result.MessageId == nil {
		t.Fatal("expected non-nil result with MessageId")
	}
	if *result.MessageId != "test-msg-id-123" {
		t.Errorf("unexpected MessageId: %s", *result.MessageId)
	}
}

func TestSNSSendNotification_JSONMarshalError(t *testing.T) {
	// Trigger json.Marshal error by passing an unserializable value in Body
	mockClient := &mockSNSClient{}
	pn := newTestSNS()
	pn.client = mockClient
	pn.platformAppArn = "arn:aws:sns:us-east-1:123:app/GCM/test"

	if err := pn.AddSubscriber("user1", "token-abc"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	// A channel cannot be marshaled to JSON
	unserializable := make(chan int)
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello", Data: map[string]any{"message": "Hello", "invalid": unserializable}},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from json.Marshal with unserializable body")
	}
}

func TestRealSNSClient_CreatePlatformEndpoint_Error(t *testing.T) {
	mockTransport := &mockHTTPTransport{
		statusCode:   400,
		responseBody: `<ErrorResponse><Error><Code>InvalidParameter</Code><Message>Invalid token</Message></Error><RequestId>test-rid</RequestId></ErrorResponse>`,
	}
	client := sns.New(sns.Options{
		Region:     "us-east-1",
		HTTPClient: &http.Client{Transport: mockTransport},
	})

	realClient := &realSNSClient{client: client}

	_, err := realClient.CreatePlatformEndpoint(context.Background(), &sns.CreatePlatformEndpointInput{
		PlatformApplicationArn: strPtr("arn:aws:sns:us-east-1:123:app/GCM/test"),
		Token:                  strPtr("bad-token"),
	})
	if err == nil {
		t.Fatal("expected error for 400 response")
	}
}

func TestRealSNSClient_Publish_Error(t *testing.T) {
	mockTransport := &mockHTTPTransport{
		statusCode:   500,
		responseBody: `<ErrorResponse><Error><Code>InternalFailure</Code><Message>Service error</Message></Error><RequestId>test-rid</RequestId></ErrorResponse>`,
	}
	client := sns.New(sns.Options{
		Region:     "us-east-1",
		HTTPClient: &http.Client{Transport: mockTransport},
	})

	realClient := &realSNSClient{client: client}

	_, err := realClient.Publish(context.Background(), &sns.PublishInput{
		TargetArn: strPtr("arn:aws:sns:us-east-1:123:endpoint/GCM/test/endpoint"),
		Message:   strPtr("test"),
	})
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
}

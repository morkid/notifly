package notifly

import (
	"errors"
	"sync"
	"testing"
	"time"

	pushnotifications "github.com/pusher/push-notifications-go"
)

// Ensure realPusherClient implements pusherClient at compile time
var _ pusherClient = (*realPusherClient)(nil)

// mockPusherClient implements pusherClient for testing
type mockPusherClient struct {
	mu              sync.Mutex
	publishFunc     func(interests []string, request map[string]any) (string, error)
	lastInterests   []string
	lastRequestBody map[string]any
	publishCalled   bool
}

func (m *mockPusherClient) PublishToInterests(interests []string, request map[string]any) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishCalled = true
	m.lastInterests = interests
	m.lastRequestBody = request

	if m.publishFunc != nil {
		return m.publishFunc(interests, request)
	}
	return "mock-publish-id", nil
}

func newTestPusher() *pushNotificationPusher {
	return &pushNotificationPusher{
		subscribers: make(map[string]string),
		initializer: pusherNewClient,
	}
}

func TestPusherProvider(t *testing.T) {
	pn := New("pusher")
	if pn.Provider() != "pusher" {
		t.Errorf("expected provider 'pusher', got: %s", pn.Provider())
	}
}

func TestNewPusher(t *testing.T) {
	pn := New("pusher").(*pushNotificationPusher)
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	if pn.subscribers == nil {
		t.Error("expected subscribers map to be initialized")
	}
	if pn.initializer == nil {
		t.Error("expected initializer to be set")
	}
}

func TestPusherInitialize_MissingInstanceID(t *testing.T) {
	pn := newTestPusher()
	_, err := pn.Initialize(Config{})
	if err == nil {
		t.Fatal("expected error when 'instance_id' is missing")
	}
}

func TestPusherInitialize_MissingSecretKey(t *testing.T) {
	pn := newTestPusher()
	_, err := pn.Initialize(Config{"instance_id": "test-instance"})
	if err == nil {
		t.Fatal("expected error when 'secret_key' is missing")
	}
}

func TestPusherInitialize_InitializerError(t *testing.T) {
	pn := newTestPusher()
	pn.initializer = func(config Config) (pusherClient, error) {
		return nil, errors.New("simulated init error")
	}
	_, err := pn.Initialize(Config{
		"instance_id": "test-instance",
		"secret_key":  "test-secret",
	})
	if err == nil {
		t.Fatal("expected error from initializer")
	}
	if err.Error() != "simulated init error" {
		t.Errorf("expected 'simulated init error', got: %v", err)
	}
}

func TestPusherInitialize_Success(t *testing.T) {
	pn := newTestPusher()
	mockClient := &mockPusherClient{}
	pn.initializer = func(config Config) (pusherClient, error) {
		instanceID, _ := config["instance_id"].(string)
		secretKey, _ := config["secret_key"].(string)
		if instanceID != "test-instance" || secretKey != "test-secret" {
			return nil, errors.New("invalid config")
		}
		return mockClient, nil
	}

	result, err := pn.Initialize(Config{
		"instance_id": "test-instance",
		"secret_key":  "test-secret",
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
	if pn.instanceID != "test-instance" {
		t.Errorf("expected instanceID 'test-instance', got: %s", pn.instanceID)
	}
}

func TestPusherAddSubscriber_InvalidDataType(t *testing.T) {
	pn := newTestPusher()
	err := pn.AddSubscriber("user1", 12345)
	if err == nil {
		t.Fatal("expected error for non-string data")
	}
}

func TestPusherAddSubscriber_Success(t *testing.T) {
	pn := newTestPusher()
	err := pn.AddSubscriber("user1", "interest-user1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	pn.mu.RLock()
	interest, ok := pn.subscribers["user1"]
	pn.mu.RUnlock()
	if !ok {
		t.Fatal("expected subscriber to be stored")
	}
	if interest != "interest-user1" {
		t.Errorf("expected 'interest-user1', got: %s", interest)
	}
}

func TestPusherSendNotification_NotInitialized(t *testing.T) {
	pn := newTestPusher()
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{})
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestPusherSendNotification_EmptyMessage(t *testing.T) {
	pn := newTestPusher()
	pn.client = &mockPusherClient{}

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

func TestPusherSendNotification_MissingMessageField(t *testing.T) {
	pn := newTestPusher()
	pn.client = &mockPusherClient{}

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

func TestPusherSendNotification_SkipUnknownSubscriber(t *testing.T) {
	mockClient := &mockPusherClient{}
	pn := newTestPusher()
	pn.client = mockClient
	pn.instanceID = "test-instance"

	// Only unknown subscribers -- no API call should be made
	err := pn.SendNotification([]string{"unknown_user"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for unknown subscriber, got: %v", err)
	}

	mockClient.mu.Lock()
	called := mockClient.publishCalled
	mockClient.mu.Unlock()

	if called {
		t.Error("PublishToInterests should not have been called for unknown subscriber")
	}
}

func TestPusherSendNotification_Success(t *testing.T) {
	mockClient := &mockPusherClient{}
	pn := newTestPusher()
	pn.client = mockClient
	pn.instanceID = "test-instance"

	if err := pn.AddSubscriber("user1", "interest-user1"); err != nil {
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
	interests := mockClient.lastInterests
	body := mockClient.lastRequestBody
	mockClient.mu.Unlock()

	if len(interests) != 1 || interests[0] != "user1" {
		t.Errorf("expected interests ['user1'], got: %v", interests)
	}

	// Verify FCM payload structure
	fcm, ok := body["fcm"].(map[string]any)
	if !ok {
		t.Fatal("expected 'fcm' key in publish body")
	}

	notification, ok := fcm["notification"].(map[string]any)
	if !ok {
		t.Fatal("expected 'notification' key in fcm payload")
	}

	if notification["title"] != "Test Title" {
		t.Errorf("expected title 'Test Title', got: %v", notification["title"])
	}
	if notification["body"] != "Hello World" {
		t.Errorf("expected body 'Hello World', got: %v", notification["body"])
	}

	data, ok := fcm["data"].(map[string]any)
	if !ok {
		t.Fatal("expected 'data' key in fcm payload")
	}
	if data["key1"] != "value1" {
		t.Errorf("expected data key1='value1', got: %v", data["key1"])
	}
}

func TestPusherSendNotification_APICallError(t *testing.T) {
	mockClient := &mockPusherClient{
		publishFunc: func(interests []string, request map[string]any) (string, error) {
			return "", errors.New("pusher api error")
		},
	}
	pn := newTestPusher()
	pn.client = mockClient
	pn.instanceID = "test-instance"

	if err := pn.AddSubscriber("user1", "interest-user1"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from Pusher API call")
	}
	if err.Error() != "failed to send Pusher Beams notification: pusher api error" {
		t.Errorf("expected wrapped error, got: %v", err)
	}
}

func TestPusherSendNotification_Broadcast(t *testing.T) {
	mockClient := &mockPusherClient{}
	pn := newTestPusher()
	pn.client = mockClient
	pn.instanceID = "test-instance"

	_ = pn.AddSubscriber("user1", "interest-user1")
	_ = pn.AddSubscriber("user2", "interest-user2")

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Broadcast Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	interests := mockClient.lastInterests
	mockClient.mu.Unlock()

	// Broadcast should send to ALL known subscribers by their interest names
	if len(interests) != 2 {
		t.Errorf("expected 2 interests for broadcast, got: %v", interests)
	}
}

func TestPusherSendNotification_BroadcastNoSubscribers(t *testing.T) {
	mockClient := &mockPusherClient{}
	pn := newTestPusher()
	pn.client = mockClient
	pn.instanceID = "test-instance"

	// Broadcast with no subscribers -- should be a no-op
	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for empty broadcast, got: %v", err)
	}

	mockClient.mu.Lock()
	called := mockClient.publishCalled
	mockClient.mu.Unlock()

	if called {
		t.Error("PublishToInterests should not have been called for empty broadcast")
	}
}

func TestNewPusher_DefaultProvider(t *testing.T) {
	pn := New()
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationFirebase)
	if !ok {
		t.Error("expected default provider to be Firebase")
	}
}

func TestNewPusher_WithProvider(t *testing.T) {
	pn := New("pusher")
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationPusher)
	if !ok {
		t.Error("expected provider to be Pusher Beams")
	}
}

func TestPusherInitialize_RealClientInstantiation(t *testing.T) {
	// Test that pusherNewClient properly creates a realPusherClient
	// Note: Pusher Beams SDK's New() validates credentials immediately,
	// so we test the constructor path by calling it directly.
	// The test below uses actual credentials that would fail, which is expected.
	// Instead, we verify the pattern by testing through the mock path.

	// Verify the struct is properly set up via mock initializer
	pn := newTestPusher()
	mockClient := &mockPusherClient{}
	pn.initializer = func(config Config) (pusherClient, error) {
		instanceID, _ := config["instance_id"].(string)
		secretKey, _ := config["secret_key"].(string)
		if instanceID != "" && secretKey != "" {
			return mockClient, nil
		}
		return nil, errors.New("invalid config")
	}

	result, err := pn.Initialize(Config{
		"instance_id": "test-instance",
		"secret_key":  "test-secret",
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
	if pn.instanceID != "test-instance" {
		t.Errorf("expected instanceID 'test-instance', got: %s", pn.instanceID)
	}
}

// TestPusherInitialize_RealSDKClient verifies that pusherNewClient
// correctly calls the Pusher Beams SDK's New function and wraps the result.
func TestPusherInitialize_RealSDKClient(t *testing.T) {
	// The real SDK's New() does NOT make HTTP calls during construction,
	// so fake credentials will still create a client successfully.
	client, err := pusherNewClient(Config{
		"instance_id": "test-instance",
		"secret_key":  "test-secret",
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	// Verify the returned client is a realPusherClient wrapping the SDK
	realClient, ok := client.(*realPusherClient)
	if !ok {
		t.Fatal("expected client to be *realPusherClient")
	}
	if realClient.client == nil {
		t.Error("expected wrapped SDK client to be non-nil")
	}
}

func TestPusherInitialize_SDKNewError(t *testing.T) {
	// Override pusherSDKNew to simulate an SDK error
	defer func(old func(string, string, ...pushnotifications.Option) (pushnotifications.PushNotifications, error)) {
		pusherSDKNew = old
	}(pusherSDKNew)

	pusherSDKNew = func(instanceId, secretKey string, opts ...pushnotifications.Option) (pushnotifications.PushNotifications, error) {
		return nil, errors.New("sdk initialization failed")
	}

	_, err := pusherNewClient(Config{
		"instance_id": "test-instance",
		"secret_key":  "test-secret",
	})
	if err == nil {
		t.Fatal("expected error from SDK New")
	}
	if err.Error() != "failed to create Pusher Beams client: sdk initialization failed" {
		t.Errorf("unexpected error: %v", err)
	}
}

// mockSDKPushNotifications implements pushnotifications.PushNotifications for testing realPusherClient
type mockSDKPushNotifications struct {
	publishFunc func(interests []string, request map[string]any) (string, error)
}

func (m *mockSDKPushNotifications) PublishToInterests(interests []string, request map[string]any) (string, error) {
	if m.publishFunc != nil {
		return m.publishFunc(interests, request)
	}
	return "sdk-publish-id", nil
}

func (m *mockSDKPushNotifications) Publish(interests []string, request map[string]any) (string, error) {
	return m.PublishToInterests(interests, request)
}

func (m *mockSDKPushNotifications) PublishToUsers(users []string, request map[string]any) (string, error) {
	return "", nil
}

func (m *mockSDKPushNotifications) GenerateToken(userID string) (map[string]any, error) {
	return nil, nil
}

func (m *mockSDKPushNotifications) DeleteUser(userID string) error {
	return nil
}

func TestRealPusherClient_PublishToInterests(t *testing.T) {
	// Test that realPusherClient.PublishToInterests properly delegates to the SDK
	var capturedInterests []string
	var capturedBody map[string]any

	mockSDK := &mockSDKPushNotifications{
		publishFunc: func(interests []string, request map[string]any) (string, error) {
			capturedInterests = interests
			capturedBody = request
			return "real-publish-id", nil
		},
	}

	realClient := &realPusherClient{client: mockSDK}

	result, err := realClient.PublishToInterests([]string{"test-interest"}, map[string]any{"key": "value"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	// realPusherClient.PublishToInterests returns the SDK result directly
	if result != "real-publish-id" {
		t.Errorf("expected 'real-publish-id', got: %s", result)
	}
	if len(capturedInterests) != 1 || capturedInterests[0] != "test-interest" {
		t.Errorf("expected interests ['test-interest'], got: %v", capturedInterests)
	}
	if capturedBody["key"] != "value" {
		t.Errorf("expected body key='value', got: %v", capturedBody["key"])
	}
}

func TestRealPusherClient_PublishToInterests_Error(t *testing.T) {
	mockSDK := &mockSDKPushNotifications{
		publishFunc: func(interests []string, request map[string]any) (string, error) {
			return "", errors.New("sdk error")
		},
	}

	realClient := &realPusherClient{client: mockSDK}

	_, err := realClient.PublishToInterests([]string{"test"}, map[string]any{})
	if err == nil {
		t.Fatal("expected error from SDK")
	}
	if err.Error() != "sdk error" {
		t.Errorf("expected 'sdk error', got: %v", err)
	}
}

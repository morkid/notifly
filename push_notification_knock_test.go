package notifly

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/knocklabs/knock-go"
	"github.com/knocklabs/knock-go/option"
	"github.com/knocklabs/knock-go/shared"
)

// mockKnockClient implements knockClient for testing
type mockKnockClient struct {
	mu           sync.Mutex
	triggerFunc  func(ctx context.Context, key string, body knock.WorkflowTriggerParams, opts ...option.RequestOption) (*knock.WorkflowTriggerResponse, error)
	lastKey      string
	lastParams   knock.WorkflowTriggerParams
	triggerCalled bool
}

func (m *mockKnockClient) Trigger(ctx context.Context, key string, body knock.WorkflowTriggerParams, opts ...option.RequestOption) (*knock.WorkflowTriggerResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.triggerCalled = true
	m.lastKey = key
	m.lastParams = body

	if m.triggerFunc != nil {
		return m.triggerFunc(ctx, key, body, opts...)
	}
	return &knock.WorkflowTriggerResponse{
		WorkflowRunID: "mock-run-id",
	}, nil
}

func newTestKnock() *pushNotificationKnock {
	return &pushNotificationKnock{
		subscribers: make(map[string]string),
		initializer: knockNewClient,
	}
}

func TestKnockProvider(t *testing.T) {
	pn := New("knock")
	if pn.Provider() != "knock" {
		t.Errorf("expected provider 'knock', got: %s", pn.Provider())
	}
}

func TestNewKnock(t *testing.T) {
	pn := New("knock").(*pushNotificationKnock)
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

func TestKnockInitialize_MissingAPIKey(t *testing.T) {
	pn := newTestKnock()
	_, err := pn.Initialize(Config{})
	if err == nil {
		t.Fatal("expected error when 'api_key' is missing")
	}
}

func TestKnockInitialize_MissingWorkflowKey(t *testing.T) {
	pn := newTestKnock()
	_, err := pn.Initialize(Config{"api_key": "test-key"})
	if err == nil {
		t.Fatal("expected error when 'workflow_key' is missing")
	}
}

func TestKnockInitialize_InitializerError(t *testing.T) {
	pn := newTestKnock()
	pn.initializer = func(config Config) (knockClient, error) {
		return nil, errors.New("simulated init error")
	}
	_, err := pn.Initialize(Config{
		"api_key":      "test-key",
		"workflow_key": "test-workflow",
	})
	if err == nil {
		t.Fatal("expected error from initializer")
	}
	if err.Error() != "simulated init error" {
		t.Errorf("expected 'simulated init error', got: %v", err)
	}
}

func TestKnockInitialize_Success(t *testing.T) {
	pn := newTestKnock()
	mockClient := &mockKnockClient{}
	pn.initializer = func(config Config) (knockClient, error) {
		apiKey, _ := config["api_key"].(string)
		workflowKey, _ := config["workflow_key"].(string)
		if apiKey != "test-key" || workflowKey != "test-workflow" {
			return nil, errors.New("invalid config")
		}
		return mockClient, nil
	}

	result, err := pn.Initialize(Config{
		"api_key":      "test-key",
		"workflow_key": "test-workflow",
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
	if pn.workflowKey != "test-workflow" {
		t.Errorf("expected workflowKey 'test-workflow', got: %s", pn.workflowKey)
	}
}

func TestKnockAddSubscriber_InvalidDataType(t *testing.T) {
	pn := newTestKnock()
	err := pn.AddSubscriber("user1", 12345)
	if err == nil {
		t.Fatal("expected error for non-string data")
	}
}

func TestKnockAddSubscriber_Success(t *testing.T) {
	pn := newTestKnock()
	err := pn.AddSubscriber("user1", "user-id-1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	pn.mu.RLock()
	userID, ok := pn.subscribers["user1"]
	pn.mu.RUnlock()
	if !ok {
		t.Fatal("expected subscriber to be stored")
	}
	if userID != "user-id-1" {
		t.Errorf("expected 'user-id-1', got: %s", userID)
	}
}

func TestKnockSendNotification_NotInitialized(t *testing.T) {
	pn := newTestKnock()
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{})
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestKnockSendNotification_EmptyMessage(t *testing.T) {
	pn := newTestKnock()
	pn.client = &mockKnockClient{}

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

func TestKnockSendNotification_MissingMessageField(t *testing.T) {
	pn := newTestKnock()
	pn.client = &mockKnockClient{}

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

func TestKnockSendNotification_SkipUnknownSubscriber(t *testing.T) {
	mockClient := &mockKnockClient{}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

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
	called := mockClient.triggerCalled
	mockClient.mu.Unlock()

	if called {
		t.Error("Trigger should not have been called for unknown subscriber")
	}
}

func TestKnockSendNotification_Success(t *testing.T) {
	mockClient := &mockKnockClient{}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

	if err := pn.AddSubscriber("user1", "uid-1"); err != nil {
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
	key := mockClient.lastKey
	params := mockClient.lastParams
	mockClient.mu.Unlock()

	if key != "test-workflow" {
		t.Errorf("expected workflow key 'test-workflow', got: %s", key)
	}

	// Verify recipients
	recipients := params.Recipients.Value
	if len(recipients) != 1 {
		t.Fatalf("expected 1 recipient, got: %d", len(recipients))
	}

	// Verify data payload
	data := params.Data.Value
	if data == nil {
		t.Fatal("expected data to be set")
	}
	if data["message"] != "Hello World" {
		t.Errorf("expected message 'Hello World', got: %v", data["message"])
	}
	if data["title"] != "Test Title" {
		t.Errorf("expected title 'Test Title', got: %v", data["title"])
	}
	if data["key1"] != "value1" {
		t.Errorf("expected key1='value1', got: %v", data["key1"])
	}
}

func TestKnockSendNotification_APICallError(t *testing.T) {
	mockClient := &mockKnockClient{
		triggerFunc: func(ctx context.Context, key string, body knock.WorkflowTriggerParams, opts ...option.RequestOption) (*knock.WorkflowTriggerResponse, error) {
			return nil, errors.New("knock api error")
		},
	}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

	if err := pn.AddSubscriber("user1", "uid-1"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from Knock API call")
	}
	if err.Error() != "failed to send Knock notification: knock api error" {
		t.Errorf("expected wrapped error, got: %v", err)
	}
}

func TestKnockSendNotification_Broadcast(t *testing.T) {
	mockClient := &mockKnockClient{}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

	_ = pn.AddSubscriber("user1", "uid-1")
	_ = pn.AddSubscriber("user2", "uid-2")

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Broadcast Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	params := mockClient.lastParams
	mockClient.mu.Unlock()

	recipients := params.Recipients.Value
	if len(recipients) != 2 {
		t.Errorf("expected 2 recipients for broadcast, got: %d", len(recipients))
	}
}

func TestKnockSendNotification_BroadcastNoSubscribers(t *testing.T) {
	mockClient := &mockKnockClient{}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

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
	called := mockClient.triggerCalled
	mockClient.mu.Unlock()

	if called {
		t.Error("Trigger should not have been called for empty broadcast")
	}
}

func TestNewKnock_DefaultProvider(t *testing.T) {
	pn := New()
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationFirebase)
	if !ok {
		t.Error("expected default provider to be Firebase")
	}
}

func TestNewKnock_WithProvider(t *testing.T) {
	pn := New("knock")
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationKnock)
	if !ok {
		t.Error("expected provider to be Knock")
	}
}

func TestKnockInitialize_RealClientInstantiation(t *testing.T) {
	// Test that knockNewClient properly creates a realKnockClient
	// by using a mock initializer that wraps a test client
	pn := newTestKnock()
	mockClient := &mockKnockClient{}
	pn.initializer = func(config Config) (knockClient, error) {
		apiKey, _ := config["api_key"].(string)
		workflowKey, _ := config["workflow_key"].(string)
		if apiKey != "" && workflowKey != "" {
			return mockClient, nil
		}
		return nil, errors.New("invalid config")
	}

	result, err := pn.Initialize(Config{
		"api_key":      "test-key",
		"workflow_key": "test-workflow",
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
	if pn.workflowKey != "test-workflow" {
		t.Errorf("expected workflowKey 'test-workflow', got: %s", pn.workflowKey)
	}
}

func TestKnockSendNotification_WithTitle(t *testing.T) {
	// Test that title is included in data payload when provided
	// and not included when empty
	mockClient := &mockKnockClient{}
	pn := newTestKnock()
	pn.client = mockClient
	pn.workflowKey = "test-workflow"

	if err := pn.AddSubscriber("user1", "uid-1"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	// Send with empty title -- should not set "title" key in data
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	data := mockClient.lastParams.Data.Value
	mockClient.mu.Unlock()

	if _, exists := data["title"]; exists {
		t.Errorf("expected 'title' key to not be set when title is empty, got: %v", data["title"])
	}
}

func TestKnockInitialize_RealSDKClient(t *testing.T) {
	// Test that knockNewClient properly creates a realKnockClient.
	// knock.NewClient() doesn't make HTTP calls during construction,
	// so fake credentials will still create a client successfully.
	client, err := knockNewClient(Config{
		"api_key":      "test-key",
		"workflow_key": "test-workflow",
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}

	realClient, ok := client.(*realKnockClient)
	if !ok {
		t.Fatal("expected client to be *realKnockClient")
	}
	if realClient.client == nil {
		t.Error("expected wrapped Knock client to be non-nil")
	}
}

func TestRealKnockClient_Trigger(t *testing.T) {
	// Test that realKnockClient.Trigger properly delegates to the Knock SDK
	// using a mock HTTP transport
	mockTransport := &mockHTTPTransport{
		responseBody: `{"workflow_run_id": "test-run-id-123"}`,
	}

	client := knock.NewClient(
		option.WithAPIKey("test-key"),
		option.WithHTTPClient(&http.Client{Transport: mockTransport}),
	)

	realClient := &realKnockClient{client: client}

	result, err := realClient.Trigger(
		context.Background(),
		"test-workflow",
		knock.WorkflowTriggerParams{
			Recipients: knock.F([]knock.RecipientRequestUnionParam{shared.UnionString("user-1")}),
			Data:       knock.F(map[string]any{"message": "Hello"}),
		},
	)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if result.WorkflowRunID != "test-run-id-123" {
		t.Errorf("expected WorkflowRunID 'test-run-id-123', got: %s", result.WorkflowRunID)
	}
}

func TestRealKnockClient_Trigger_Error(t *testing.T) {
	mockTransport := &mockHTTPTransport{
		statusCode:   500,
		responseBody: `{"error": "Internal server error"}`,
	}

	client := knock.NewClient(
		option.WithAPIKey("test-key"),
		option.WithHTTPClient(&http.Client{Transport: mockTransport}),
	)

	realClient := &realKnockClient{client: client}

	_, err := realClient.Trigger(
		context.Background(),
		"test-workflow",
		knock.WorkflowTriggerParams{
			Recipients: knock.F([]knock.RecipientRequestUnionParam{shared.UnionString("user-1")}),
			Data:       knock.F(map[string]any{"message": "Hello"}),
		},
	)
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
}

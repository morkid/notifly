package notifly

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/messaging"
	"google.golang.org/api/option"
)

type mockFCMClient struct {
	sendFunc                 func(ctx context.Context, msg *messaging.Message) (string, error)
	subscribeToTopicFunc     func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error)
	unsubscribeFromTopicFunc func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error)
}

func (m *mockFCMClient) Send(ctx context.Context, msg *messaging.Message) (string, error) {
	if m.sendFunc != nil {
		return m.sendFunc(ctx, msg)
	}
	return "mock-message-id", nil
}

func (m *mockFCMClient) SubscribeToTopic(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
	if m.subscribeToTopicFunc != nil {
		return m.subscribeToTopicFunc(ctx, tokens, topic)
	}
	return &messaging.TopicManagementResponse{}, nil
}

func (m *mockFCMClient) UnsubscribeFromTopic(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
	if m.unsubscribeFromTopicFunc != nil {
		return m.unsubscribeFromTopicFunc(ctx, tokens, topic)
	}
	return &messaging.TopicManagementResponse{}, nil
}

func newTestPN() *pushNotificationFirebase {
	return &pushNotificationFirebase{
		subscribers: make(map[string]string),
	}
}

func fakeCredentials(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "fake-credentials.json")
	content := `{
		"type": "service_account",
		"project_id": "test-project",
		"private_key_id": "abc123def456",
		"private_key": "-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQCw\n-----END PRIVATE KEY-----\n",
		"client_email": "test@test-project.iam.gserviceaccount.com",
		"client_id": "123456789012345678901",
		"auth_uri": "https://accounts.google.com/o/oauth2/auth",
		"token_uri": "https://oauth2.googleapis.com/token"
	}`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write fake credentials: %v", err)
	}
	return path
}

func TestFirebaseProvider(t *testing.T) {
	pn := New("firebase")
	if pn.Provider() != "firebase" {
		t.Errorf("expected provider 'firebase', got: %s", pn.Provider())
	}
}

func TestNewPushNotificationFirebase(t *testing.T) {
	pn := New("firebase").(*pushNotificationFirebase)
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

func TestInitialize_MissingCredentials(t *testing.T) {
	pn := New("firebase")
	_, err := pn.Initialize(Config{})
	if err == nil {
		t.Fatal("expected error when both 'credentials' and 'credentials_file' are missing")
	}
}

func TestInitialize_InitializerError(t *testing.T) {
	pn := newTestPN()
	pn.initializer = func(config Config) (fcmClient, error) {
		return nil, errors.New("simulated init error")
	}
	_, err := pn.Initialize(Config{"credentials_file": "/fake/path"})
	if err == nil {
		t.Fatal("expected error from initializer")
	}
	if err.Error() != "simulated init error" {
		t.Errorf("expected 'simulated init error', got: %v", err)
	}
}

func TestInitialize_SuccessWithFile(t *testing.T) {
	pn := newTestPN()
	mockClient := &mockFCMClient{}
	pn.initializer = func(config Config) (fcmClient, error) {
		if _, ok := config["credentials_file"]; !ok {
			return nil, errors.New("missing credentials_file")
		}
		return mockClient, nil
	}

	result, err := pn.Initialize(Config{"credentials_file": "/fake/path"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result != pn {
		t.Error("expected Initialize to return the same instance")
	}
	if pn.client != mockClient {
		t.Error("expected client to be set correctly")
	}
}

func TestInitialize_SuccessWithCredentialsMap(t *testing.T) {
	pn := newTestPN()
	mockClient := &mockFCMClient{}
	pn.initializer = func(config Config) (fcmClient, error) {
		credMap, ok := config["credentials"].(map[string]any)
		if !ok {
			return nil, errors.New("missing credentials map")
		}
		if _, err := json.Marshal(credMap); err != nil {
			return nil, err
		}
		return mockClient, nil
	}

	result, err := pn.Initialize(Config{
		"credentials": map[string]any{
			"type": "service_account",
		},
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
}

func TestAddSubscriber_InvalidDataType(t *testing.T) {
	pn := newTestPN()
	err := pn.AddSubscriber("user1", 12345)
	if err == nil {
		t.Fatal("expected error for non-string data")
	}
}

func TestAddSubscriber_Success(t *testing.T) {
	pn := newTestPN()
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

func TestSendNotification_NotInitialized(t *testing.T) {
	pn := newTestPN()
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{})
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestSendNotification_EmptyMessage(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error for empty message")
	}
	if err.Error() != "notification body must contain a non-empty 'message' field" {
		t.Errorf("expected 'notification body must contain a non-empty message field', got: %v", err)
	}
}

func TestSendNotification_SkipUnknownSubscriber(t *testing.T) {
	pn := newTestPN()
	called := false
	pn.client = &mockFCMClient{
		sendFunc: func(ctx context.Context, msg *messaging.Message) (string, error) {
			called = true
			return "", nil
		},
	}

	err := pn.SendNotification([]string{"unknown_user"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for unknown subscriber, got: %v", err)
	}
	if called {
		t.Error("Send should not have been called for unknown subscriber")
	}
}

func TestSendNotification_Success(t *testing.T) {
	pn := newTestPN()

	var capturedMsg *messaging.Message
	pn.client = &mockFCMClient{
		sendFunc: func(ctx context.Context, msg *messaging.Message) (string, error) {
			capturedMsg = msg
			return "msg-id-123", nil
		},
	}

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

	if capturedMsg == nil {
		t.Fatal("expected message to be sent")
	}
	if capturedMsg.Token != "device-token-xyz" {
		t.Errorf("expected token 'device-token-xyz', got: %s", capturedMsg.Token)
	}
	if capturedMsg.Notification.Title != "Test Title" {
		t.Errorf("expected title 'Test Title', got: %s", capturedMsg.Notification.Title)
	}
	if capturedMsg.Notification.Body != "Hello World" {
		t.Errorf("expected body 'Hello World', got: %s", capturedMsg.Notification.Body)
	}
	if capturedMsg.Data["key1"] != "value1" {
		t.Errorf("expected data key1='value1', got: %s", capturedMsg.Data["key1"])
	}
}

func TestSendNotification_FCMError(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{
		sendFunc: func(ctx context.Context, msg *messaging.Message) (string, error) {
			return "", errors.New("fcm send failed")
		},
	}

	if err := pn.AddSubscriber("user1", "device-token-xyz"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from FCM send")
	}
}

func TestSendNotification_Broadcast(t *testing.T) {
	pn := newTestPN()

	var capturedMsg *messaging.Message
	pn.client = &mockFCMClient{
		sendFunc: func(ctx context.Context, msg *messaging.Message) (string, error) {
			capturedMsg = msg
			return "msg-id-broadcast", nil
		},
	}

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Broadcast Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if capturedMsg == nil {
		t.Fatal("expected message to be sent")
	}
	if capturedMsg.Condition != "'.' in topics" {
		t.Errorf("expected condition \"'.' in topics\", got: %s", capturedMsg.Condition)
	}
	if capturedMsg.Notification.Title != "Broadcast" {
		t.Errorf("expected title 'Broadcast', got: %s", capturedMsg.Notification.Title)
	}
	if capturedMsg.Notification.Body != "Broadcast Hello" {
		t.Errorf("expected body 'Broadcast Hello', got: %s", capturedMsg.Notification.Body)
	}
}

func TestSendNotification_BroadcastFCMError(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{
		sendFunc: func(ctx context.Context, msg *messaging.Message) (string, error) {
			return "", errors.New("fcm broadcast failed")
		},
	}

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from FCM broadcast")
	}
}

func TestSubscribeToBroadcast_NotInitialized(t *testing.T) {
	pn := newTestPN()
	err := pn.SubscribeToBroadcast("token-abc")
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestSubscribeToBroadcast_Success(t *testing.T) {
	pn := newTestPN()

	var capturedTokens []string
	var capturedTopic string
	pn.client = &mockFCMClient{
		subscribeToTopicFunc: func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
			capturedTokens = tokens
			capturedTopic = topic
			return &messaging.TopicManagementResponse{}, nil
		},
	}

	err := pn.SubscribeToBroadcast("token-abc")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if len(capturedTokens) != 1 || capturedTokens[0] != "token-abc" {
		t.Errorf("expected tokens ['token-abc'], got: %v", capturedTokens)
	}
	if capturedTopic != "." {
		t.Errorf("expected topic '.', got: %s", capturedTopic)
	}
}

func TestSubscribeToBroadcast_FCMError(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{
		subscribeToTopicFunc: func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
			return nil, errors.New("subscribe failed")
		},
	}

	err := pn.SubscribeToBroadcast("token-abc")
	if err == nil {
		t.Fatal("expected error from subscribe")
	}
}

func TestUnsubscribeFromBroadcast_NotInitialized(t *testing.T) {
	pn := newTestPN()
	err := pn.UnsubscribeFromBroadcast("token-abc")
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestUnsubscribeFromBroadcast_Success(t *testing.T) {
	pn := newTestPN()

	var capturedTokens []string
	var capturedTopic string
	pn.client = &mockFCMClient{
		unsubscribeFromTopicFunc: func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
			capturedTokens = tokens
			capturedTopic = topic
			return &messaging.TopicManagementResponse{}, nil
		},
	}

	err := pn.UnsubscribeFromBroadcast("token-abc")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if len(capturedTokens) != 1 || capturedTokens[0] != "token-abc" {
		t.Errorf("expected tokens ['token-abc'], got: %v", capturedTokens)
	}
	if capturedTopic != "." {
		t.Errorf("expected topic '.', got: %s", capturedTopic)
	}
}

func TestUnsubscribeFromBroadcast_FCMError(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{
		unsubscribeFromTopicFunc: func(ctx context.Context, tokens []string, topic string) (*messaging.TopicManagementResponse, error) {
			return nil, errors.New("unsubscribe failed")
		},
	}

	err := pn.UnsubscribeFromBroadcast("token-abc")
	if err == nil {
		t.Fatal("expected error from unsubscribe")
	}
}

func TestSendNotification_MissingMessageField(t *testing.T) {
	pn := newTestPN()
	pn.client = &mockFCMClient{}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Data: map[string]any{"other": "value"}},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error for missing 'message' field")
	}
	if err.Error() != "notification body must contain a non-empty 'message' field" {
		t.Errorf("expected 'notification body must contain a non-empty message field', got: %v", err)
	}
}

func TestDefaultFirebaseInit_MissingCredentials(t *testing.T) {
	_, err := defaultFirebaseInit(Config{})
	if err == nil {
		t.Error("expected error when both 'credentials' and 'credentials_file' are missing")
	}
}

func TestDefaultFirebaseInit_WithCredentialsMap(t *testing.T) {
	credMap := map[string]any{
		"type":           "service_account",
		"project_id":     "test-project",
		"private_key_id": "abc123def456",
		"private_key":    "-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQCw\n-----END PRIVATE KEY-----",
		"client_email":   "test@test-project.iam.gserviceaccount.com",
		"client_id":      "123456789012345678901",
		"auth_uri":       "https://accounts.google.com/o/oauth2/auth",
		"token_uri":      "https://oauth2.googleapis.com/token",
	}

	client, err := defaultFirebaseInit(Config{"credentials": credMap})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

func TestDefaultFirebaseInit_WithCredentialsMap_MarshalError(t *testing.T) {
	_, err := defaultFirebaseInit(Config{
		"credentials": map[string]any{
			"invalid": make(chan int),
		},
	})
	if err == nil {
		t.Error("expected error from credentials marshal")
	}
}

func TestDefaultFirebaseInit_NewAppError(t *testing.T) {
	defer func(orig func(ctx context.Context, config *firebase.Config, opts ...option.ClientOption) (*firebase.App, error)) {
		firebaseNewApp = orig
	}(firebaseNewApp)
	firebaseNewApp = func(ctx context.Context, config *firebase.Config, opts ...option.ClientOption) (*firebase.App, error) {
		return nil, errors.New("app init failed")
	}

	_, err := defaultFirebaseInit(Config{
		"credentials": map[string]any{
			"type": "service_account",
		},
	})
	if err == nil {
		t.Error("expected error from NewApp")
	}
}

func TestDefaultFirebaseInit_MessagingWithoutProjectID(t *testing.T) {
	_, err := defaultFirebaseInit(Config{
		"credentials": map[string]any{},
	})
	if err == nil {
		t.Error("expected error when no project ID in credentials")
	}
}

func TestDefaultFirebaseInit_InvalidFile(t *testing.T) {
	_, err := defaultFirebaseInit(Config{"credentials_file": "/nonexistent/creds.json"})
	if err == nil {
		t.Error("expected error for non-existent credentials file")
	}
}

func TestDefaultFirebaseInit_SuccessfulInit(t *testing.T) {
	credPath := fakeCredentials(t)

	client, err := defaultFirebaseInit(Config{"credentials_file": credPath})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

func TestInitialize_EmptyProvider(t *testing.T) {
	pn := New()
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
}

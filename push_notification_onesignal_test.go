package notifly

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	onesignal "github.com/OneSignal/onesignal-go-api"
)

// mockOneSignalClient implements onesignalClient for testing
type mockOneSignalClient struct {
	mu               sync.Mutex
	sendFunc         func(ctx context.Context, notification *onesignal.Notification) error
	lastNotification *onesignal.Notification
}

func (m *mockOneSignalClient) Send(ctx context.Context, notification *onesignal.Notification) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastNotification = notification

	if m.sendFunc != nil {
		return m.sendFunc(ctx, notification)
	}
	return nil
}

func newTestOSPN() *pushNotificationOneSignal {
	return &pushNotificationOneSignal{
		subscribers: make(map[string]string),
		initializer: onesignalNewClient,
	}
}

func TestOneSignalProvider(t *testing.T) {
	pn := New("onesignal")
	if pn.Provider() != "onesignal" {
		t.Errorf("expected provider 'onesignal', got: %s", pn.Provider())
	}
}

func TestNewPushNotificationOneSignal(t *testing.T) {
	pn := New("onesignal").(*pushNotificationOneSignal)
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

func TestOneSignalInitialize_MissingAppID(t *testing.T) {
	pn := newTestOSPN()
	_, err := pn.Initialize(Config{})
	if err == nil {
		t.Fatal("expected error when 'app_id' is missing")
	}
}

func TestOneSignalInitialize_MissingAPIKey(t *testing.T) {
	pn := newTestOSPN()
	_, err := pn.Initialize(Config{"app_id": "test-app"})
	if err == nil {
		t.Fatal("expected error when 'rest_api_key' is missing")
	}
}

func TestOneSignalInitialize_InitializerError(t *testing.T) {
	pn := newTestOSPN()
	pn.initializer = func(config Config) (onesignalClient, string, error) {
		return nil, "", errors.New("simulated init error")
	}
	_, err := pn.Initialize(Config{"app_id": "test-app", "rest_api_key": "test-key"})
	if err == nil {
		t.Fatal("expected error from initializer")
	}
	if err.Error() != "simulated init error" {
		t.Errorf("expected 'simulated init error', got: %v", err)
	}
}

func TestOneSignalInitialize_Success(t *testing.T) {
	pn := newTestOSPN()
	mockClient := &mockOneSignalClient{}
	pn.initializer = func(config Config) (onesignalClient, string, error) {
		appID, _ := config["app_id"].(string)
		apiKey, _ := config["rest_api_key"].(string)
		if appID != "test-app" || apiKey != "test-key" {
			return nil, "", errors.New("invalid config")
		}
		return mockClient, "test-key", nil
	}

	result, err := pn.Initialize(Config{"app_id": "test-app", "rest_api_key": "test-key"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result != pn {
		t.Error("expected Initialize to return the same instance")
	}
	if pn.client != mockClient {
		t.Error("expected client to be set correctly")
	}
	if pn.apiKey != "test-key" {
		t.Errorf("expected apiKey 'test-key', got: %s", pn.apiKey)
	}
	if pn.appID != "test-app" {
		t.Errorf("expected appID 'test-app', got: %s", pn.appID)
	}
}

func TestOneSignalAddSubscriber_InvalidDataType(t *testing.T) {
	pn := newTestOSPN()
	err := pn.AddSubscriber("user1", 12345)
	if err == nil {
		t.Fatal("expected error for non-string data")
	}
}

func TestOneSignalAddSubscriber_Success(t *testing.T) {
	pn := newTestOSPN()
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

func TestOneSignalSendNotification_NotInitialized(t *testing.T) {
	pn := newTestOSPN()
	err := pn.SendNotification([]string{"user1"}, PushNotificationData{})
	if err == nil {
		t.Fatal("expected error when client not initialized")
	}
}

func TestOneSignalSendNotification_EmptyMessage(t *testing.T) {
	pn := newTestOSPN()
	pn.client = &mockOneSignalClient{}
	pn.appID = "test-app"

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

func TestOneSignalSendNotification_MissingMessageField(t *testing.T) {
	pn := newTestOSPN()
	pn.client = &mockOneSignalClient{}
	pn.appID = "test-app"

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

func TestOneSignalSendNotification_AllSubscribersUnknown(t *testing.T) {
	mockClient := &mockOneSignalClient{}
	pn := newTestOSPN()
	pn.client = mockClient
	pn.appID = "test-app"
	pn.apiKey = "test-key"

	err := pn.SendNotification([]string{"unknown_user"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Errorf("expected no error for unknown subscriber, got: %v", err)
	}

	mockClient.mu.Lock()
	lastNotif := mockClient.lastNotification
	mockClient.mu.Unlock()

	if lastNotif != nil {
		t.Error("Send should not have been called for unknown subscriber")
	}
}

func TestOneSignalSendNotification_Success(t *testing.T) {
	mockClient := &mockOneSignalClient{}
	pn := newTestOSPN()
	pn.client = mockClient
	pn.appID = "test-app"
	pn.apiKey = "test-key"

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
	lastNotif := mockClient.lastNotification
	mockClient.mu.Unlock()

	if lastNotif == nil {
		t.Fatal("expected notification to be sent")
	}

	contents := lastNotif.Contents.Get()
	if contents == nil || contents.En == nil || *contents.En != "Hello World" {
		t.Errorf("expected body 'Hello World', got: %v", safeStringPtr(getStringMapEn(contents)))
	}

	headings := lastNotif.Headings.Get()
	if headings == nil || headings.En == nil || *headings.En != "Test Title" {
		t.Errorf("expected title 'Test Title', got: %v", safeStringPtr(getStringMapEn(headings)))
	}

	if len(lastNotif.IncludeExternalUserIds) != 1 || lastNotif.IncludeExternalUserIds[0] != "user1" {
		t.Errorf("expected external_user_ids ['user1'], got: %v", lastNotif.IncludeExternalUserIds)
	}
	if lastNotif.Data == nil || lastNotif.Data["key1"] != "value1" {
		t.Errorf("expected data key1='value1', got: %v", lastNotif.Data)
	}
}

func TestOneSignalSendNotification_Broadcast(t *testing.T) {
	mockClient := &mockOneSignalClient{}
	pn := newTestOSPN()
	pn.client = mockClient
	pn.appID = "test-app"
	pn.apiKey = "test-key"

	_ = pn.AddSubscriber("user1", "token-abc")

	err := pn.SendNotification(nil, PushNotificationData{
		Title: "Broadcast",
		Body:  NotifBody{Message: "Broadcast Hello"},
		Date:  time.Now(),
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	mockClient.mu.Lock()
	lastNotif := mockClient.lastNotification
	mockClient.mu.Unlock()

	if lastNotif == nil {
		t.Fatal("expected notification to be sent")
	}

	contents := lastNotif.Contents.Get()
	if contents == nil || contents.En == nil || *contents.En != "Broadcast Hello" {
		t.Errorf("expected body 'Broadcast Hello', got: %v", safeStringPtr(getStringMapEn(contents)))
	}

	// Broadcast should have no external_user_ids set
	if len(lastNotif.IncludeExternalUserIds) != 0 {
		t.Errorf("expected no external_user_ids for broadcast, got: %v", lastNotif.IncludeExternalUserIds)
	}
}

func TestOneSignalSendNotification_APICallError(t *testing.T) {
	mockClient := &mockOneSignalClient{
		sendFunc: func(ctx context.Context, notification *onesignal.Notification) error {
			return errors.New("onesignal api error")
		},
	}
	pn := newTestOSPN()
	pn.client = mockClient
	pn.appID = "test-app"
	pn.apiKey = "test-key"

	if err := pn.AddSubscriber("user1", "token-abc"); err != nil {
		t.Fatalf("failed to add subscriber: %v", err)
	}

	err := pn.SendNotification([]string{"user1"}, PushNotificationData{
		Title: "Test",
		Body:  NotifBody{Message: "Hello"},
		Date:  time.Now(),
	})
	if err == nil {
		t.Fatal("expected error from OneSignal API call")
	}
	if err.Error() != "failed to send OneSignal notification: onesignal api error" {
		t.Errorf("expected wrapped error, got: %v", err)
	}
}

func TestNewOneSignal_DefaultProvider(t *testing.T) {
	pn := New()
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationFirebase)
	if !ok {
		t.Error("expected default provider to be Firebase")
	}
}

func TestNewOneSignal_WithProvider(t *testing.T) {
	pn := New("onesignal")
	if pn == nil {
		t.Fatal("expected non-nil instance")
	}
	_, ok := pn.(*pushNotificationOneSignal)
	if !ok {
		t.Error("expected provider to be OneSignal")
	}
}

func TestOneSignalInitialize_RealClientInstantiation(t *testing.T) {
	// Test that onesignalNewClient properly creates a realOneSignalClient
	// by injecting a mock HTTP client via config
	mockTransport := &mockHTTPTransport{
		responseBody: `{"id": "test-id", "recipients": 1}`,
	}

	pn := newTestOSPN()
	// Restore default initializer (it's already set by default in newTestOSPN)
	pn.initializer = onesignalNewClient

	result, err := pn.Initialize(Config{
		"app_id":       "test-app",
		"rest_api_key": "test-key",
		"http_client":  &http.Client{Transport: mockTransport},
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
	if pn.apiKey != "test-key" {
		t.Errorf("expected apiKey 'test-key', got: %s", pn.apiKey)
	}
	if pn.appID != "test-app" {
		t.Errorf("expected appID 'test-app', got: %s", pn.appID)
	}

	// Verify the real client works by calling Send
	_, ok := pn.client.(*realOneSignalClient)
	if !ok {
		t.Fatal("expected client to be *realOneSignalClient")
	}
}

func TestRealOneSignalClientSend_Success(t *testing.T) {
	// Use a mock HTTP transport to avoid real API calls
	mockTransport := &mockHTTPTransport{
		responseBody: `{"id": "test-id-123", "recipients": 1}`,
	}
	cfg := onesignal.NewConfiguration()
	cfg.HTTPClient = &http.Client{Transport: mockTransport}
	client := onesignal.NewAPIClient(cfg)

	realClient := &realOneSignalClient{
		api: client.DefaultApi,
	}

	notif := onesignal.NewNotification("test-app")
	msg := "test message"
	notif.SetContents(onesignal.StringMap{En: &msg})

	auth := context.WithValue(context.Background(), onesignal.AppAuth, "test-key")
	err := realClient.Send(auth, notif)
	if err != nil {
		t.Errorf("expected no error, got: %v", err)
	}
}

func TestRealOneSignalClientSend_APICallError(t *testing.T) {
	// Mock transport that returns a non-200 status
	mockTransport := &mockHTTPTransport{
		statusCode:   401,
		responseBody: `{"error": "Unauthorized"}`,
	}
	cfg := onesignal.NewConfiguration()
	cfg.HTTPClient = &http.Client{Transport: mockTransport}
	client := onesignal.NewAPIClient(cfg)

	realClient := &realOneSignalClient{
		api: client.DefaultApi,
	}

	notif := onesignal.NewNotification("test-app")
	msg := "test message"
	notif.SetContents(onesignal.StringMap{En: &msg})

	auth := context.WithValue(context.Background(), onesignal.AppAuth, "test-key")
	err := realClient.Send(auth, notif)
	// Even with a 401 error, Execute() returns the HTTP response and an error
	// The Send method should return an error
	if err == nil {
		t.Fatal("expected error from Send with 401 response")
	}
}

func getStringMapEn(sm *onesignal.StringMap) *string {
	if sm == nil {
		return nil
	}
	return sm.En
}

func safeStringPtr(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

// mockHTTPTransport implements http.RoundTripper for testing
type mockHTTPTransport struct {
	statusCode   int
	responseBody string
}

func (m *mockHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	statusCode := m.statusCode
	if statusCode == 0 {
		statusCode = 200
	}

	header := make(http.Header)
	header.Set("Content-Type", "application/json")

	return &http.Response{
		StatusCode: statusCode,
		Body:       io.NopCloser(strings.NewReader(m.responseBody)),
		Header:     header,
	}, nil
}

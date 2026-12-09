package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAlertSettingsAndTestDelivery(t *testing.T) {
	a, path := newConfigTestApp(t)
	admin, cookie := settingsTestLogin(t, a)
	var deliveries atomic.Int64
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Text string }
		if r.Method != http.MethodPost || r.URL.Path != "/hooks/fixture" ||
			json.NewDecoder(r.Body).Decode(&body) != nil || !strings.Contains(body.Text, "тестовое уведомление") {
			t.Error("unexpected Mattermost test message")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		deliveries.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	const bot = "123456:fixture_bot"
	const legacy = "https://legacy.example/private-fixture"
	const endpoint = "/api/settings/alerts/test"
	hook := receiver.URL + "/hooks/fixture"
	testBody := fmt.Sprintf(`{"channel":"mattermost","alert_mattermost_webhook":%q}`, hook)
	if w := settingsRequest(admin, http.MethodPost, endpoint, testBody, nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous test delivery: %d", w.Code)
	}
	if w := settingsRequest(admin, http.MethodPost, endpoint, testBody, cookie); w.Code != http.StatusOK || deliveries.Load() != 1 {
		t.Fatalf("draft test delivery: %d %s", w.Code, w.Body)
	}
	if a.Cfg.Snapshot().AlertMattermostURL != "" {
		t.Fatal("testing the draft saved its webhook")
	}
	put := func(body string) *httptest.ResponseRecorder {
		r := settingsRequest(admin, http.MethodPut, "/api/settings", body, cookie)
		for _, secret := range []string{bot, hook, legacy} {
			if strings.Contains(r.Body.String(), secret) {
				t.Fatal("saving settings exposed a credential")
			}
		}
		return r
	}
	if r := put(fmt.Sprintf(`{"alert_mattermost_webhook":%q,"alert_webhook":%q,"alert_telegram_token":%q,"alert_telegram_chat_id":"@alerts"}`, hook, legacy, bot)); r.Code != http.StatusOK {
		t.Fatalf("save settings: %d %s", r.Code, r.Body)
	}
	if r := put(`{"alert_mattermost_webhook":"https://example.invalid/not-a-hook"}`); r.Code != http.StatusBadRequest {
		t.Fatalf("invalid URL accepted: %d", r.Code)
	}
	r := settingsRequest(admin, http.MethodGet, "/api/settings", "", cookie)
	for _, secret := range []string{bot, hook, legacy} {
		if strings.Contains(r.Body.String(), secret) {
			t.Fatal("reading settings exposed a credential")
		}
	}
	if w := settingsRequest(admin, http.MethodPost, endpoint, `{"channel":"mattermost"}`, cookie); w.Code != http.StatusOK || deliveries.Load() != 2 {
		t.Fatalf("saved channel test: %d %s", w.Code, w.Body)
	}
	if r := put(`{"model_id":"fixture","alert_mattermost_webhook":""}`); r.Code != http.StatusOK {
		t.Fatalf("clear one channel: %d %s", r.Code, r.Body)
	}
	cfg := loadTestConfig(t, path)
	if cfg.AlertTelegramToken != bot || cfg.AlertTelegramChat != "@alerts" || cfg.AlertMattermostURL != "" || cfg.AlertWebhook != legacy {
		t.Fatal("the settings update did not preserve omitted secrets or clear the selected channel")
	}
}

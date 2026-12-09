package monitor

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/store"
)

type alertTransport func(*http.Request) (*http.Response, error)

func (f alertTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newAlertTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "alerts.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestBudgetAlertsFanOutOnThresholdChanges(t *testing.T) {
	cfg := config.Default()
	cfg.AlertTelegramToken, cfg.AlertTelegramChat = "123456:fixture", "-100123"
	cfg.AlertMattermostURL = "https://mattermost.example/hooks/fixture"
	cfg.AlertYandexToken, cfg.AlertYandexChat = "fixture-yandex", "0/0/demo"
	cfg.AlertWebhook = "https://hooks.example/legacy"
	st := newAlertTestStore(t)
	keyID, err := st.CreateKey(t.Context(), "Fixture", "fixture", []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	p := New(st, nil, nil, config.NewRuntime(cfg), slog.New(slog.NewTextHandler(io.Discard, nil)))
	var mutex sync.Mutex
	delivered := map[string][]map[string]any{}
	p.alertClient.Transport = alertTransport(func(r *http.Request) (*http.Response, error) {
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		mutex.Lock()
		delivered[r.URL.Host] = append(delivered[r.URL.Host], payload)
		mutex.Unlock()
		if r.URL.Host == "api.telegram.org" && r.URL.Path != "/bot123456:fixture/sendMessage" {
			t.Error("unexpected Telegram method")
		}
		if r.URL.Host == "botapi.messenger.yandex.net" {
			if r.URL.Path != "/bot/v1/messages/sendText/" || r.Header.Get("Authorization") != "OAuth fixture-yandex" {
				t.Error("unexpected Yandex method or authentication")
			}
		} else if r.Header.Get("Authorization") != "" {
			t.Error("Yandex credentials were sent to a different channel")
		}
		if r.URL.Host == "mattermost.example" {
			return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("error"))}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})
	for _, percent := range []float64{10, 81, 83, 96, 97} {
		p.checkAlerts(t.Context(), keyID, store.Sample{Used5h: percent, TS: time.Now()})
	}
	for _, host := range []string{"api.telegram.org", "mattermost.example", "botapi.messenger.yandex.net", "hooks.example"} {
		if n := len(delivered[host]); n != 2 {
			t.Fatalf("%s received %d alerts, want 2", host, n)
		}
	}
	telegram := delivered["api.telegram.org"]
	if telegram[0]["chat_id"] != float64(-100123) || !strings.Contains(telegram[0]["text"].(string), "Предупреждение") ||
		!strings.Contains(telegram[1]["text"].(string), "Критический") {
		t.Fatal("Telegram payload didn't include the chat and both severity labels")
	}
	if got := delivered["mattermost.example"][0]["text"]; !strings.Contains(got.(string), "**Предупреждение") {
		t.Fatal("Mattermost payload didn't contain formatted text")
	}
	yandex := delivered["botapi.messenger.yandex.net"]
	if yandex[0]["chat_id"] != "0/0/demo" || yandex[0]["important"] != false || yandex[1]["important"] != true {
		t.Fatal("Yandex payload didn't include chat ID and severity")
	}
	if got := delivered["hooks.example"][1]; got["key_id"] != float64(keyID) || got["level"] != "crit" || got["used_5h"] != float64(96) {
		t.Fatalf("legacy payload changed: %+v", got)
	}
	history, err := st.AlertHistory(t.Context(), 0, "mattermost", 20)
	if err != nil || len(history) != 2 || history[0].Status != "failed" || !history[0].Retryable {
		t.Fatalf("delivery history: %+v, %v", history, err)
	}
	failed := history[0].ID
	if err := p.RetryAlert(t.Context(), failed); err == nil {
		t.Fatal("Mattermost retry should receive 503")
	}
	if err := p.RetryAlert(t.Context(), failed); !errors.Is(err, store.ErrAlertAlreadyRetried) {
		t.Fatalf("the original attempt has already been retried: %v", err)
	}
	history, err = st.AlertHistory(t.Context(), 0, "mattermost", 20)
	if err != nil || len(history) != 3 || history[0].RetryOf != failed || history[1].Retryable ||
		len(delivered["api.telegram.org"]) != 2 {
		t.Fatalf("retry must affect only Mattermost: %+v, %v", history, err)
	}
}

func TestAlertRulesAndKeyStatusSurviveNewPoller(t *testing.T) {
	st := newAlertTestStore(t)
	ctx := t.Context()
	id, err := st.CreateKey(ctx, "Fixture", "fixture", []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.AlertWebhook = "https://hooks.example/fixture"
	cfg.AlertMattermostURL = "https://mattermost.example/hooks/fixture"
	cfg.AlertRules = map[string][]string{"webhook": {"crit", "key_error", "key_recovered"}, "mattermost": {}}
	newPoller := func() *Poller {
		p := New(st, nil, nil, config.NewRuntime(cfg), slog.New(slog.NewTextHandler(io.Discard, nil)))
		p.alertClient.Transport = alertTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "hooks.example" {
				t.Error("disabled Mattermost channel received a message")
			}
			return &http.Response{StatusCode: 204, Body: io.NopCloser(strings.NewReader(""))}, nil
		})
		return p
	}
	p := newPoller()
	sample := store.Sample{Used5h: 81, TS: time.Now()}
	p.checkAlerts(ctx, id, sample)
	p.checkKeyAlert(ctx, id, true)
	p.checkKeyAlert(ctx, id, false)
	p = newPoller()
	p.checkKeyAlert(ctx, id, false)
	p.checkKeyAlert(ctx, id, true)
	p.checkKeyAlert(ctx, id, true)
	sample.Used5h = 99
	p.checkAlerts(ctx, id, sample)
	newPoller().checkAlerts(ctx, id, sample)
	history, err := st.AlertHistory(ctx, 0, "", 20)
	if err != nil || len(history) != 3 {
		t.Fatalf("history: %+v, %v", history, err)
	}
	for i, want := range []string{"crit", "key_recovered", "key_error"} {
		if history[i].Event.Level != want || history[i].Channel != "webhook" || history[i].Status != "sent" {
			t.Fatalf("history[%d] = %+v", i, history[i])
		}
	}
}

func TestYandexTestAlertUsesDraftCredentials(t *testing.T) {
	cfg := config.Default()
	p := New(newAlertTestStore(t), nil, nil, config.NewRuntime(cfg), nil)
	draft := *cfg
	draft.AlertYandexToken, draft.AlertYandexChat = "fixture-only", "0/0/draft"
	p.alertClient.Transport = alertTransport(func(r *http.Request) (*http.Response, error) {
		var body struct {
			ChatID string `json:"chat_id"`
			Text   string `json:"text"`
		}
		if r.Header.Get("Authorization") != "OAuth fixture-only" || json.NewDecoder(r.Body).Decode(&body) != nil ||
			body.ChatID != "0/0/draft" || !strings.Contains(body.Text, "тестовое уведомление") {
			t.Error("unexpected Yandex draft test payload")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true,"message_id":1}`))}, nil
	})
	if err := p.TestAlert(t.Context(), &draft, "yandex"); err != nil {
		t.Fatal(err)
	}
	if p.cfg.Snapshot().AlertYandexToken != "" {
		t.Fatal("test delivery stored the draft token")
	}
}

func TestAlertDeliveryDoesNotExposeURL(t *testing.T) {
	cfg := config.Default()
	cfg.AlertTelegramToken, cfg.AlertTelegramChat = "123456:fixture", "@alerts"
	p := New(newAlertTestStore(t), nil, nil, config.NewRuntime(cfg), nil)
	p.alertClient.Transport = alertTransport(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New(r.URL.String())
	})
	err := p.TestAlert(t.Context(), cfg, "telegram")
	if err == nil || strings.Contains(err.Error(), cfg.AlertTelegramToken) {
		t.Fatal("failed Telegram delivery must not expose the bot token")
	}
	p.alertClient.Transport = alertTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":false}`))}, nil
	})
	if err := p.TestAlert(t.Context(), cfg, "telegram"); err == nil {
		t.Fatal("Telegram reported failure in the response body")
	}
}

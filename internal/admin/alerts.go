package admin

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/httpx"
	"naparnikadmin/internal/monitor"
	"naparnikadmin/internal/store"
)

// Пустая строка удаляет значение. Отсутствующее поле сохраняет прежнее.
type alertInputs struct {
	Webhook       *string `json:"alert_webhook,omitempty"`
	TelegramToken *string `json:"alert_telegram_token,omitempty"`
	TelegramChat  *string `json:"alert_telegram_chat_id,omitempty"`
	MattermostURL *string `json:"alert_mattermost_webhook,omitempty"`
	YandexToken   *string `json:"alert_yandex_token,omitempty"`
	YandexChat    *string `json:"alert_yandex_chat_id,omitempty"`
}

func (s *Server) alertHistory(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	before, err := parseOptInt64(query, "before")
	channel := query.Get("channel")
	if err != nil || (channel != "" && !slices.Contains(config.AlertChannels(), channel)) {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный фильтр истории уведомлений"})
		return
	}
	const pageSize = 30
	rows, err := s.Store.AlertHistory(r.Context(), before, channel, pageSize+1)
	if err != nil {
		s.fail(w, err)
		return
	}
	var next int64
	if len(rows) > pageSize {
		rows = rows[:pageSize]
		next = rows[len(rows)-1].ID
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"attempts": rows, "next_before": next})
}

func (s *Server) retryAlert(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil || id <= 0 {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный номер попытки"})
		return
	}
	if err := s.Monitor.RetryAlert(r.Context(), id); err != nil {
		status := http.StatusBadGateway
		switch {
		case errors.Is(err, store.ErrNotFound):
			status = http.StatusNotFound
		case errors.Is(err, store.ErrAlertAlreadyRetried), errors.Is(err, monitor.ErrChannelNotConfigured):
			status = http.StatusConflict
		}
		httpx.JSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (in alertInputs) apply(cfg *config.Config) error {
	for _, item := range []struct{ input, target *string }{
		{in.Webhook, &cfg.AlertWebhook},
		{in.TelegramToken, &cfg.AlertTelegramToken},
		{in.TelegramChat, &cfg.AlertTelegramChat},
		{in.MattermostURL, &cfg.AlertMattermostURL},
		{in.YandexToken, &cfg.AlertYandexToken},
		{in.YandexChat, &cfg.AlertYandexChat},
	} {
		if item.input != nil {
			*item.target = strings.TrimSpace(*item.input)
		}
	}
	return cfg.ValidateAlertChannels()
}

func (s *Server) testAlert(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
		alertInputs
	}
	if err := httpx.ReadJSON(w, r, &req, 8192); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Не удалось разобрать параметры канала"})
		return
	}
	var inputs alertInputs
	switch req.Channel {
	case "telegram":
		inputs.TelegramToken, inputs.TelegramChat = req.TelegramToken, req.TelegramChat
	case "mattermost":
		inputs.MattermostURL = req.MattermostURL
	case "yandex":
		inputs.YandexToken, inputs.YandexChat = req.YandexToken, req.YandexChat
	case "webhook":
		inputs.Webhook = req.Webhook
	default:
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неизвестный канал уведомлений"})
		return
	}
	candidate := *s.Cfg.Snapshot()
	if err := inputs.apply(&candidate); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.Monitor.TestAlert(r.Context(), &candidate, req.Channel); err != nil {
		httpx.JSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]bool{"ok": true})
}

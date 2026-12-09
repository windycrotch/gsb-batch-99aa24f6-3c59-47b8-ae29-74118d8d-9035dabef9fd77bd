package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/store"
)

type alertDelivery struct {
	endpoint      string
	authorization string
	payload       any
}

func alertRequest(cfg *config.Config, channel string, alert store.AlertEvent) alertDelivery {
	switch channel {
	case "webhook":
		return alertDelivery{endpoint: cfg.AlertWebhook, payload: map[string]any{
			"key_id": alert.KeyID, "level": alert.Level,
			"used_5h": alert.Sample.Used5h, "used_week": alert.Sample.UsedWeek,
			"threshold": map[string]float64{"warn": alert.Warn, "crit": alert.Crit},
			"time":      alert.Sample.TS.UTC().Format(time.RFC3339),
		}}
	case "telegram":
		if cfg.AlertTelegramToken == "" || cfg.AlertTelegramChat == "" {
			return alertDelivery{}
		}
		var chatID any = cfg.AlertTelegramChat
		if id, err := strconv.ParseInt(cfg.AlertTelegramChat, 10, 64); err == nil {
			chatID = id
		}
		return alertDelivery{
			endpoint: "https://api.telegram.org/bot" + cfg.AlertTelegramToken + "/sendMessage",
			payload:  map[string]any{"chat_id": chatID, "text": alertText(alert, false)},
		}
	case "mattermost":
		if cfg.AlertMattermostURL == "" {
			return alertDelivery{}
		}
		return alertDelivery{endpoint: cfg.AlertMattermostURL, payload: map[string]string{"text": alertText(alert, true)}}
	case "yandex":
		if cfg.AlertYandexToken == "" || cfg.AlertYandexChat == "" {
			return alertDelivery{}
		}
		return alertDelivery{
			endpoint:      "https://botapi.messenger.yandex.net/bot/v1/messages/sendText/",
			authorization: "OAuth " + cfg.AlertYandexToken,
			payload: map[string]any{
				"chat_id": cfg.AlertYandexChat, "text": alertText(alert, true),
				"important": alert.Level == "crit", "disable_web_page_preview": true,
			},
		}
	default:
		return alertDelivery{}
	}
}

func alertText(alert store.AlertEvent, markdown bool) string {
	if alert.Level == "test" {
		return "Naparnik Admin · тестовое уведомление\nКанал получает уведомления о расходе лимитов."
	}
	title, threshold := "Предупреждение о расходе лимита", alert.Warn
	if alert.Level == "crit" {
		title, threshold = "Критический расход лимита", alert.Crit
	}
	name := fmt.Sprintf("#%d", alert.KeyID)
	if cleaned := strings.Join(strings.Fields(alert.KeyName), " "); cleaned != "" {
		runes := []rune(cleaned)
		name = string(runes[:min(len(runes), 120)])
	}
	if markdown {
		title = "**" + title + "**"
		// Название ключа выводится как текст. Оно не должно создавать ссылки или упоминания.
		name = strings.NewReplacer("@", "＠", "\\", "\\\\", "`", "\\`", "*", "\\*", "_", "\\_", "[", "\\[", "]", "\\]", "<", "&lt;", ">", "&gt;", "~", "\\~").Replace(name)
	}
	switch alert.Level {
	case "key_error":
		return fmt.Sprintf("Naparnik Admin · ключ недоступен\nКлюч: %s\nПроверьте ключ и тариф в админке.", name)
	case "key_recovered":
		return fmt.Sprintf("Naparnik Admin · доступ к ключу восстановлен\nКлюч: %s", name)
	}
	text := fmt.Sprintf("Naparnik Admin · %s\nКлюч: %s\nЗа 5 часов: %.1f%% · за неделю: %.1f%%\nПорог: %g%%",
		title, name, alert.Sample.Used5h, alert.Sample.UsedWeek, threshold)
	if reset := alert.Sample.Reset5h; reset != nil {
		text += "\nСброс 5-часового окна: " + reset.UTC().Format("02.01 15:04 UTC")
	}
	if reset := alert.Sample.ResetWk; reset != nil {
		text += "\nСброс недельного окна: " + reset.UTC().Format("02.01 15:04 UTC")
	}
	return text
}

func (p *Poller) sendAlert(ctx context.Context, channel string, delivery alertDelivery) error {
	data, err := json.Marshal(delivery.payload)
	if err != nil {
		return errors.New("не удалось сформировать уведомление")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, delivery.endpoint, bytes.NewReader(data))
	if err != nil {
		return errors.New("неверный адрес канала")
	}
	req.Header.Set("Content-Type", "application/json")
	if delivery.authorization != "" {
		req.Header.Set("Authorization", delivery.authorization)
	}
	client := p.alertClient
	if channel == "webhook" {
		// Сохраняем прежнюю обработку редиректов универсального вебхука.
		legacy := *client
		legacy.CheckRedirect = nil
		client = &legacy
	}
	resp, err := client.Do(req)
	if err != nil {
		// Ошибки net/http могут содержать полный URL с токеном или ключом вебхука.
		return errors.New("не удалось подключиться к каналу или истёк таймаут")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("канал ответил HTTP %d", resp.StatusCode)
	}
	if channel == "telegram" || channel == "yandex" {
		var result struct{ OK bool }
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result); err != nil || !result.OK {
			return errors.New("сервис не подтвердил отправку")
		}
	}
	return nil
}

var ErrChannelNotConfigured = errors.New("канал не настроен. Укажите параметры и повторите проверку")

func (p *Poller) deliverAlert(ctx context.Context, cfg *config.Config, channel string, event store.AlertEvent, retryOf int64) error {
	delivery := alertRequest(cfg, channel, event)
	if delivery.endpoint == "" {
		return ErrChannelNotConfigured
	}
	id, err := p.store.StartAlert(ctx, channel, event, retryOf)
	if err != nil {
		p.log.Warn("не удалось начать запись в истории уведомлений", "channel", channel, "err", err)
		if retryOf != 0 || event.Level == "test" {
			return err
		}
	}
	sendErr := p.sendAlert(ctx, channel, delivery)
	if id != 0 {
		status, message := "sent", ""
		if sendErr != nil {
			status, message = "failed", sendErr.Error()
		}
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := p.store.FinishAlert(finishCtx, id, status, message); err != nil {
			p.log.Warn("не удалось записать результат отправки", "channel", channel, "id", id, "err", err)
		}
	}
	return sendErr
}

// TestAlert отправляет одно тестовое уведомление и записывает результат.
func (p *Poller) TestAlert(ctx context.Context, cfg *config.Config, channel string) error {
	return p.deliverAlert(ctx, cfg, channel, store.AlertEvent{
		Level: "test", Sample: store.Sample{TS: time.Now()}, Warn: cfg.WarnPercent, Crit: cfg.CritPercent,
	}, 0)
}

func (p *Poller) RetryAlert(ctx context.Context, id int64) error {
	attempt, err := p.store.AlertAttempt(ctx, id)
	if err != nil {
		return err
	}
	if !attempt.Retryable {
		return store.ErrAlertAlreadyRetried
	}
	return p.deliverAlert(ctx, p.cfg.Snapshot(), attempt.Channel, attempt.Event, id)
}

func (p *Poller) dispatchAlert(ctx context.Context, cfg *config.Config, event store.AlertEvent) {
	var deliveries sync.WaitGroup
	for _, channel := range config.AlertChannels() {
		if !slices.Contains(cfg.AlertsForChannel(channel), event.Level) {
			continue
		}
		deliveries.Add(1)
		go func() {
			defer deliveries.Done()
			err := p.deliverAlert(ctx, cfg, channel, event, 0)
			if err != nil && !errors.Is(err, ErrChannelNotConfigured) {
				p.log.Warn("алерт не доставлен", "channel", channel, "key_id", event.KeyID, "err", err)
			}
		}()
	}
	deliveries.Wait()
}

package config

import (
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

func AlertChannels() []string { return []string{"webhook", "telegram", "mattermost", "yandex"} }

// AlertsForChannel defaults to budget notifications for older configurations.
func (c *Config) AlertsForChannel(channel string) []string {
	if rules, ok := c.AlertRules[channel]; ok {
		return rules
	}
	return []string{"warn", "crit"}
}

func ValidateAlertRules(rules map[string][]string) error {
	for channel, events := range rules {
		if !slices.Contains(AlertChannels(), channel) {
			return errors.New("неизвестный канал в правилах уведомлений")
		}
		seen := map[string]bool{}
		for _, event := range events {
			switch event {
			case "warn", "crit", "key_error", "key_recovered":
			default:
				return errors.New("неизвестное событие в правилах уведомлений")
			}
			if seen[event] {
				return errors.New("событие повторяется в правилах канала")
			}
			seen[event] = true
		}
	}
	return nil
}

var (
	telegramToken  = regexp.MustCompile(`^[0-9]{1,20}:[A-Za-z0-9_-]{1,128}$`)
	telegramChat   = regexp.MustCompile(`^@[A-Za-z0-9_]{1,64}$`)
	mattermostHook = regexp.MustCompile(`/hooks/[A-Za-z0-9_-]+$`)
	yandexToken    = regexp.MustCompile(`^[A-Za-z0-9._~+/=-]{1,512}$`)
)

// ValidateAlertChannels проверяет сохранённые параметры готовых каналов.
func (c *Config) ValidateAlertChannels() error {
	if c.AlertTelegramToken != "" && !telegramToken.MatchString(c.AlertTelegramToken) {
		return errors.New("Telegram: укажите токен бота в формате 123456:…")
	}
	if c.AlertTelegramToken != "" || c.AlertTelegramChat != "" {
		id, err := strconv.ParseInt(c.AlertTelegramChat, 10, 64)
		if (err != nil || id == 0) && !telegramChat.MatchString(c.AlertTelegramChat) {
			return errors.New("Telegram: укажите числовой ID чата или @имя")
		}
	}
	if c.AlertMattermostURL != "" {
		u, err := url.Parse(c.AlertMattermostURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" ||
			u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" ||
			!mattermostHook.MatchString(u.Path) || strings.Contains(u.RawPath, "%") {
			return errors.New("Mattermost: укажите URL входящего вебхука вида https://сервер/hooks/…")
		}
	}
	if c.AlertYandexToken != "" && !yandexToken.MatchString(c.AlertYandexToken) {
		return errors.New("Яндекс Мессенджер: укажите OAuth-токен бота")
	}
	if (c.AlertYandexToken != "" && c.AlertYandexChat == "") ||
		len(c.AlertYandexChat) > 512 || strings.ContainsFunc(c.AlertYandexChat, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return errors.New("Яндекс Мессенджер: укажите ID чата без пробелов")
	}
	return nil
}

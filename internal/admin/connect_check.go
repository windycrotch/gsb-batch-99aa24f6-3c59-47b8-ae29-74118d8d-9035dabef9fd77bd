package admin

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/gateway"
	"naparnikadmin/internal/httpx"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/store"
)

type connectionCheck struct {
	Stage   string `json:"stage"`
	Status  string `json:"status"`
	Message string `json:"message"`
	Detail  string `json:"detail,omitempty"`
}

func (s *Server) checkConnection(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TokenID  int64  `json:"token_id"`
		Protocol string `json:"protocol"`
		Address  string `json:"listener_address"`
	}
	if err := httpx.ReadJSON(w, r, &req, 4096); err != nil || req.TokenID <= 0 || req.Address == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Выберите токен, клиент и слушатель."})
		return
	}
	switch req.Protocol {
	case "openai", "responses", "anthropic", "gemini":
	default:
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неизвестный протокол."})
		return
	}

	checks := []connectionCheck{checkListener(r.Context(), s.Cfg.Snapshot().Listeners, req.Address)}
	token, principal := s.checkConnectionToken(r.Context(), req.TokenID, req.Protocol)
	checks = append(checks, token)
	if principal != nil && s.Upstream != nil {
		checks = append(checks, s.checkConnectionUpstream(r.Context(), principal.Key))
	} else {
		checks = append(checks, connectionCheck{Stage: "upstream", Status: "skip", Message: "Для проверки нужен действующий токен и ключ."})
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, map[string]any{"checks": checks})
}

func checkListener(ctx context.Context, listeners []config.Listener, address string) connectionCheck {
	// Сетевой адрес берётся только из конфигурации активного шлюза.
	for _, l := range listeners {
		if l.Addr != address || l.Disabled || l.Kind != config.KindGateway {
			continue
		}
		host, port, err := net.SplitHostPort(l.Addr)
		if err != nil {
			return connectionCheck{Stage: "listener", Status: "error", Message: "Некорректный адрес слушателя."}
		}
		switch host {
		case "", "0.0.0.0":
			host = "127.0.0.1"
		case "::":
			host = "::1"
		}
		dialer := net.Dialer{Timeout: 2 * time.Second}
		conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
		if err != nil {
			return connectionCheck{Stage: "listener", Status: "error", Message: "Сервер не смог подключиться к порту шлюза."}
		}
		_ = conn.Close()
		return connectionCheck{Stage: "listener", Status: "ok", Message: "Порт шлюза принимает соединения с сервера."}
	}
	return connectionCheck{Stage: "listener", Status: "error", Message: "Включённый слушатель шлюза с этим адресом не найден."}
}

func (s *Server) checkConnectionToken(ctx context.Context, id int64, protocol string) (connectionCheck, *gateway.Principal) {
	enc, err := s.Store.TokenSecret(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return connectionCheck{Stage: "token", Status: "error", Message: "Токен больше не существует."}, nil
	}
	if err != nil {
		return connectionCheck{Stage: "token", Status: "error", Message: "Не удалось прочитать токен."}, nil
	}
	if enc == "" {
		return connectionCheck{Stage: "token", Status: "warning", Message: "Значение старого токена не сохранено. Для проверки в мастере выпустите новый токен."}, nil
	}
	plain, err := s.Cipher.Decrypt([]byte(enc))
	if err != nil {
		return connectionCheck{Stage: "token", Status: "error", Message: "Не удалось расшифровать токен."}, nil
	}
	auth := gateway.Auth{Store: s.Store, Cipher: s.Cipher}
	principal, err := auth.Check(ctx, plain, protocol)
	if err != nil {
		switch gateway.FromError(err).Code {
		case "protocol_not_allowed":
			return connectionCheck{Stage: "token", Status: "error", Message: "Токен ограничен другим протоколом. Выберите совместимый токен."}, nil
		case "no_active_tariff":
			return connectionCheck{Stage: "token", Status: "error", Message: "Привязанный ключ отключён в админке."}, nil
		default:
			return connectionCheck{Stage: "token", Status: "error", Message: "Токен недействителен или привязанный ключ недоступен."}, nil
		}
	}
	if principal.Token.ID != id {
		return connectionCheck{Stage: "token", Status: "error", Message: "Сохранённое значение не соответствует выбранному токену."}, nil
	}
	return connectionCheck{Stage: "token", Status: "ok", Message: "Токен подходит для выбранного протокола. Привязанный ключ включён."}, principal
}

func (s *Server) checkConnectionUpstream(ctx context.Context, key string) connectionCheck {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	budget, err := s.Upstream.Budget(ctx, key)
	if err != nil {
		check := connectionCheck{Stage: "upstream", Status: "error", Detail: budgetErrorDetail(err)}
		switch gateway.FromError(err).Status {
		case http.StatusUnauthorized, http.StatusForbidden:
			check.Message = "API Напарника отклонил ключ или доступ к нему."
		case http.StatusPaymentRequired:
			check.Status = "warning"
			check.Message = "API Напарника сообщает об исчерпанном лимите или неактивном тарифе."
		case http.StatusTooManyRequests:
			check.Status = "warning"
			check.Message = "API Напарника ограничил частоту обращений. Повторите позже."
		default:
			check.Message = "Не удалось получить бюджет от API Напарника."
		}
		return check
	}
	if budget.Limits.Sliding5h.UsedPercent >= 100 || budget.Limits.Weekly.UsedPercent >= 100 {
		return connectionCheck{Stage: "upstream", Status: "warning", Message: "API доступен, одно из окон лимита исчерпано."}
	}
	return connectionCheck{Stage: "upstream", Status: "ok", Message: "API Напарника ответил на запрос бюджета."}
}

// Never expose upstream response bodies, URLs, or text from transport errors.
func budgetErrorDetail(err error) string {
	var fault *naparnik.Fault
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var op *net.OpError
	var timeout net.Error
	switch {
	case errors.As(err, &fault):
		return fmt.Sprintf("GET /budget · HTTP %d", fault.Status)
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return "GET /budget · истекло время ожидания ответа."
	case errors.As(err, &dns):
		return "GET /budget · имя сервера не разрешается через DNS."
	case errors.As(err, &cert):
		return "GET /budget · не удалось проверить сертификат HTTPS."
	case errors.As(err, &op):
		return "GET /budget · ошибка сетевого соединения."
	default:
		return "GET /budget · запрос завершился ошибкой до получения корректного ответа."
	}
}

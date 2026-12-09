# Подключение IDE

[Быстрый старт Naparnik Admin](../README.md#быстрый-старт)

Статусы клиентов в мастере «Подключение».

| Клиент | Статус в мастере |
| --- | --- |
| Cline | Проверено |
| Kilo Code | Проверено |
| Continue (VS Code, JetBrains) | Проверено |
| Zed | Проверено |
| JetBrains AI Assistant | Не проверено |
| Qoder | Проверено |
| Claude Code | Не проверено |
| DSH (DeepSeek Harness) | Проверено |
| Codex CLI | Проверено |
| Grok Build | Проверено |
| Gemini CLI | Не проверено |
| OpenCode | Проверено |
| ZCode | Проверено |
| Проверка через curl | Проверено |

На стенде `http://aids:47833/v1` проверяли `/v1/models`, потоковые ответы, многоходовый диалог, вызов клиентского инструмента и продолжение после его результата, а также откат истории.

DeepSeek Harness Web 0.2.2-rc.5 с `dsh-btw` 1.4.4 проверен на Windows x64 с реальным API 1С:Напарника. После обрыва SSE команда `/btw` получила ответ в отдельном диалоге, а основной запрос восстановился из истории без повторной отправки реплики. [Отчёт о проверке](https://github.com/dsdred/1c-naparnik-admin/pull/12)

Шлюз учитывает `X-DeepSeek-Harness-Session-Id` в Anthropic Messages и OpenAI Chat Completions. Запросы с типом сессии `subagent` ведутся отдельно. Если DSH не передал ID и во время восстановления прислал отличающуюся историю, шлюз открывает отдельный диалог и сохраняет возможность повторить исходный запрос в основной сессии.

Точные настройки для каждого клиента собирает мастер в разделе «Подключение» админки — там же актуальные адрес шлюза и значение токена. Ниже — те же варианты текстом.

В мастере выберите клиент, токен и слушатель, затем нажмите **«Проверить подключение»**. Отдельные результаты покажут, доступен ли порт со стороны сервера, подходит ли токен для протокола выбранного клиента и отвечает ли API Напарника на чтение бюджета. Проверка проходит без генерации ответа. Для проверки DNS, сетевого доступа и сертификата HTTPS со стороны клиента запустите предложенную команду `curl` на компьютере с IDE.

В примерах используется порт обычной локальной установки `47831`. Для локального Docker Compose используйте `47851`. При подключении с другого компьютера возьмите адрес слушателя из мастера.

## Cline / Kilo Code / Continue / Zed

Выберите провайдер «OpenAI Compatible».

```
Base URL: http://127.0.0.1:47831/v1
API Key:  nr_...            (токен из админки)
Model:    naparnik          (id модели из настроек админки)
```

## Qoder IDE

1. В Naparnik Admin откройте **«Подключение → Qoder»**. Выберите адрес шлюза и токен из админки с протоколом **OpenAI Chat Completions** или без ограничения протокола.
2. В Qoder откройте **Settings → Models → Add model**. В поле **Provider** выберите **Custom → OpenAI Compatible**, затем **Chat Completions API**.
3. Укажите **Base URL** из мастера со суффиксом `/v1`, **API Key** (токен `nr_…` из админки) и **Model ID** (`naparnik` по умолчанию). Для локальной установки пример адреса — `http://127.0.0.1:47831/v1`, для локального Docker — `http://127.0.0.1:47851/v1`.
4. Нажмите **Validate and add model**, выберите модель в чате Qoder и отправьте короткий запрос. Его можно найти в журнале Naparnik Admin.

[Документация Qoder по подключению моделей](https://docs.qoder.com/qoder/custom-models)

## Claude Code

Убедитесь, что команда `claude --version` доступна. Укажите адрес слушателя шлюза без суффикса `/v1`, токен из админки и ID модели. Переменные действуют в текущем терминале.

**Windows PowerShell**

```powershell
$env:ANTHROPIC_BASE_URL = 'http://127.0.0.1:47831'
$env:ANTHROPIC_AUTH_TOKEN = '<токен из админки>'
claude --model naparnik
```

**Bash или Zsh**

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:47831
export ANTHROPIC_AUTH_TOKEN='<токен из админки>'
claude --model naparnik
```

Ранее потоковый текстовый ответ проверили в Claude Code 2.1.332 через Windows x64 `1.2.1-rc.2` (`790f1bc`) с реальным API 1С:Напарника. Текущий статус плитки приведён в таблице выше.

## Codex CLI

Проверено с Codex CLI 0.128.0 на Windows. Нужен токен **без ограничения протокола или с OpenAI Responses** — токен, ограниченный Chat Completions, вернёт `403 protocol_not_allowed`. Codex для пользовательских провайдеров ходит в Responses API, поэтому `wire_api = "responses"`.

Добавьте провайдера в `%USERPROFILE%\.codex\config.toml`:

```toml
model = "naparnik"
model_provider = "naparnik"

[model_providers.naparnik]
name = "Naparnik"
base_url = "http://127.0.0.1:47831/v1"
env_key = "NAPARNIK_API_KEY"
wire_api = "responses"
```

Токен вводится в текущем окне PowerShell (ввод скрыт, в новом окне его нужно ввести снова):

```powershell
$token = Read-Host 'Токен Напарника' -AsSecureString
$env:NAPARNIK_API_KEY = [System.Net.NetworkCredential]::new('', $token).Password
codex -m naparnik -c 'model_provider="naparnik"'
```

Если в `config.toml` стоит `service_tier = "default"` и CLI ругается `unknown variant default`, добавьте флаг `-c 'service_tier="flex"'`. В заголовке Codex появится `model: naparnik` — значит подключение работает.

- `Missing environment variable: NAPARNIK_API_KEY` — токен не попал в это окно: запустите `Read-Host` и Codex в одном терминале.
- `Model metadata for naparnik not found` — CLI использует запасные метаданные; если модель отвечает, работать можно.

## Grok Build

Подключение через OpenAI Chat Completions проверено в терминальном Grok Build на Windows. Клиент получил текстовый ответ от Напарника.

В мастере **«Подключение → Grok Build»** выберите слушатель и токен с доступом к OpenAI Chat Completions или без ограничения протокола. Добавьте модель в `%USERPROFILE%\.grok\config.toml` (`~/.grok/config.toml` на Linux и macOS). Если файла ещё нет, создайте его.

```toml
[model.naparnik]
name = "Напарник"
model = "naparnik"
base_url = "http://127.0.0.1:47831/v1"
api_backend = "chat_completions"
env_key = "NAPARNIK_API_KEY"
```

Возьмите адрес шлюза и ID модели из мастера. В том же окне PowerShell, где будете запускать Grok, введите токен при появлении приглашения.

```powershell
$token = Read-Host 'Токен Напарника' -AsSecureString
$env:NAPARNIK_API_KEY = [System.Net.NetworkCredential]::new('', $token).Password
grok -m naparnik
```

[Документация Grok Build по пользовательским моделям](https://github.com/xai-org/grok-build/blob/main/crates/codegen/xai-grok-pager/docs/user-guide/11-custom-models.md#configuring-custom-models)

## Gemini CLI

```bash
export GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:47831
export GEMINI_API_KEY=nr_...
gemini
```

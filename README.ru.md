# gemini-router-proxy

[English version](README.md)

Один адрес Gemini API перед множеством моделей и проектов Google Cloud. Вы запрашиваете `gemini-routed`, а прокси выбирает модель и проект, которые могут ответить сейчас, и переходит дальше, если квота кончилась, модель перегружена или молчит.

Это один бинарник на Go с родным форматом Gemini API. Он работает с Gemini SDK напрямую и как Gemini-провайдер в [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI), который добавляет форматы OpenAI и Claude.

## Зачем

Перебирать ключи по очереди долго, когда проблема в самой модели:

- Перегруженная модель часто не возвращает ошибку, а молчит 20 секунд и дольше, причём на всех проектах.
- У некоторых моделей на бесплатном тарифе нулевая квота. Спрашивать их при каждом запросе значит терять время.
- Паузы, которые хранятся только в памяти, пропадают при каждом перезапуске.

Поэтому прокси через несколько секунд тишины параллельно запускает следующую модель, помнит проекты без квоты и хранит эти сведения на диске.

## Схема

```mermaid
flowchart LR
  A[Клиент OpenAI или Claude] --> C[CLIProxyAPI]
  C --> P[gemini-router-proxy]
  G[Gemini SDK] --> P
  L[Клиент Live API] -- WebSocket --> P
  P --> M1[модель 1 на проектах 1..N]
  P -. молчит 4 с .-> M2[модель 2 на проектах 1..N]
  P -. остальное не ответило .-> M3[последний резерв]
```

| Виртуальная модель | Назначение | API |
| --- | --- | --- |
| `gemini-routed` | текст, инструменты, картинки | `generateContent`, `streamGenerateContent`, `countTokens` |
| `gemini-routed-tts` | озвучка текста | `generateContent`, `streamGenerateContent` |
| `gemini-routed-stt` | распознавание речи | `generateContent`, `streamGenerateContent` |
| `gemini-routed-live` | голос в реальном времени | `bidiGenerateContent` по WebSocket |

Имена и цепочки задаются в конфиге.

## Быстрый старт

Нужен Go 1.26 или новее либо готовый бинарник для Linux amd64 из [запуска CI](../../actions).

```sh
git clone https://github.com/1-01-dev/gemini-router-proxy
cd gemini-router-proxy
go build ./cmd/gemini-router-proxy
cp config.example.yaml config.yaml

export PROXY_API_KEY=$(openssl rand -hex 32)
export PROXY_ADMIN_KEY=$(openssl rand -hex 32)
export GEMINI_KEY_1=ключ-из-google-ai-studio
export STATE_DIRECTORY=$PWD

./gemini-router-proxy -config config.yaml -check   # показать цепочки
./gemini-router-proxy -config config.yaml
```

```sh
curl "http://127.0.0.1:8787/v1beta/models/gemini-routed:generateContent" \
  -H "x-goog-api-key: $PROXY_API_KEY" -H "Content-Type: application/json" \
  -d '{"contents":[{"role":"user","parts":[{"text":"Привет"}]}]}'
```

Кто ответил, видно в заголовках `X-Router-Model` и `X-Router-Project`.

### Служба systemd

```sh
sudo install -m 755 gemini-router-proxy /usr/local/bin/
sudo install -d /etc/gemini-router-proxy
sudo install -m 644 config.example.yaml /etc/gemini-router-proxy/config.yaml
sudo install -m 600 /dev/null /etc/gemini-router-proxy/env    # затем впишите PROXY_API_KEY=..., GEMINI_KEY_1=...
sudo install -m 644 deploy/gemini-router-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gemini-router-proxy
```

## Конфиг

Все параметры со значениями по умолчанию есть в [config.example.yaml](config.example.yaml). Главное:

```yaml
projects:
  project-1: { api_key: "${GEMINI_KEY_1}" }
  project-2: { api_key: "${GEMINI_KEY_2}" }

routes:
  - name: gemini-routed
    models:                        # пробуются сверху вниз
      - id: gemini-3.5-flash
        enabled: false
      - id: gemini-3.5-flash-lite
      - id: gemma-4-31b-it
        last_resort: true          # только когда остальное не ответило
        skip_features: [tools, media, json_schema, cached_content]
        drop_thinking_config: true
```

Параметры, которые делают разные модели взаимозаменяемыми:

- `skip_features` пропускает модель, если запросу нужно то, чего она не умеет.
- `drop_thinking_config` убирает `thinkingConfig`: Gemma его не принимает.
- `audio_only` убирает текст и системную инструкцию: специальные модели распознавания отвечают на них ошибкой.
- `default_prompt` добавляется, если в запросе нет текста. Так обычная модель становится резервом для распознавания.

### Страница состояния

Откройте `http://127.0.0.1:8787/` и введите ключ администратора. На странице видно, какая модель и какой проект ответили, ошибки, паузы и задержки. Там же включается и выключается каждая модель. Изменения сразу действуют на новые запросы, сохраняются в `state_file` и важнее поля `enabled` в конфиге, пока вы не нажмёте «Use config file values». Виртуальная модель, у которой выключено всё, пропадает из списка моделей.

## Подключение к CLIProxyAPI

Проверено с CLIProxyAPI 8.1.33. Добавьте Gemini-провайдер в её `config.yaml` (формат v8):

```yaml
api-keys:
  gemini:
    - name: gemini-router-proxy
      base-url: http://127.0.0.1:8787
      disable-cooling: true   # паузами управляет прокси
      request-retry: 0        # повторами тоже
      models:
        - { name: gemini-routed, alias: gemini-routed }
        - { name: gemini-routed-tts, alias: gemini-routed-tts }
        - { name: gemini-routed-stt, alias: gemini-routed-stt }
      keys:
        - api-key: значение-PROXY_API_KEY
```

| Через CLIProxyAPI | Работает |
| --- | --- |
| Chat Completions, Responses, Claude Messages, стриминг, вызовы инструментов | да |
| Распознавание: `input_audio` в Chat Completions или `inlineData` в `/v1beta` | да |
| Озвучка: `/v1beta/models/gemini-routed-tts:generateContent` | да |
| Live | нет, в ней нет `bidiGenerateContent` |

Клиенты Live подключаются прямо к прокси:

```
ws://127.0.0.1:8787/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key=PROXY_API_KEY
```

Модель указывается в первом сообщении: `{"setup": {"model": "models/gemini-routed-live"}}`. Перебор идёт, пока Google не подтвердит настройку. Дальше сеанс остаётся на одной модели и одном проекте. Возобновление сеанса возвращается на тот же проект, пока прокси не перезапущен.

## Маршрутизация и паузы

1. Модели пробуются по порядку. Внутри модели первым идёт проект с наименьшим числом текущих запросов, дальше по кругу.
2. Если за `hedge_after_seconds` (4 с) не пришло начало потока, параллельно запускается следующая модель. Побеждает первый ответ, вторая попытка отменяется. Запросы без стриминга ждут `unary_hedge_after_seconds` (12 с), потому что отвечают только целиком.
3. Два признака перегрузки подряд (5xx, таймаут или проигрыш параллельной попытке) ставят модель в конец цепочки на 1 минуту, затем на 2, 4 и до 15. Один удачный ответ это сбрасывает.
4. После первой порции ответа маршрут не меняется.

Параллельная попытка тратит свою квоту, а отменённую Google тоже может засчитать. `hedge_after_seconds: 0` экономит квоту ценой скорости.

Паузы считаются отдельно для каждой пары «модель и проект»:

| Ответ Google | Что происходит |
| --- | --- |
| 429 с подсказкой, когда повторить | пауза, которую просит Google |
| 429 без подсказки | 1 минута, с удвоением до 30 |
| 429, дневная квота кончилась | пауза до сброса квоты в полночь по тихоокеанскому времени |
| 429 с лимитом 0, 401, 403, 404 | блокировка; позже её проверяет фоновая проба, а не запросы клиентов |
| 5xx, таймаут, ошибка сети | 30 секунд, с удвоением до 30 минут |
| 400 | возвращается клиенту без перебора |

У моделей Live фоновой пробы нет: заблокированная модель пробуется снова после паузы.

## Безопасность

- По умолчанию прокси слушает `127.0.0.1` и не запускается без клиентских ключей. Для доступа извне поставьте перед ним обратный прокси с TLS.
- Ключи Google берутся из окружения или из конфига с правами `0600`. Если ключи вписаны в файл с более широкими правами, служба не запустится.
- Ключи Google передаются только в заголовке `x-goog-api-key`. Их нет в логах, ошибках, на странице и в файле состояния: там хранится короткий хеш, чтобы заметить замену ключа.
- Запросы и ответы не пишутся в лог и не сохраняются.
- Для статистики и настроек нужен ключ администратора. Если он не задан, подойдёт любой клиентский.
- `?key=` принимается, потому что клиенты Live в браузере не могут отправлять заголовки. Такие адреса могут попасть в логи обратного прокси.

## Ограничения

- `streamGenerateContent` всегда отвечает в формате SSE, как с `alt=sse`.
- Файлы из Files API и кешированный контент принадлежат одному проекту Google, поэтому между проектами не работают.
- Статистика после перезапуска начинается с нуля. Настройки и паузы сохраняются.

## Разработка

```sh
go vet ./... && go test -race ./...
```

Тестам хватает локальных имитаций сервера, ключи не нужны.

## Лицензия

[MIT](LICENSE). Проект не связан с Google.

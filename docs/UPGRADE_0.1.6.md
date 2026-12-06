# TeleVK 0.1.6 — обновление с 0.1.5

После успешного CI точного коммита:

```bash
cd ~/televk/source &&
git pull --ff-only origin main &&
grep -Fx '__version__ = "0.1.6"' televk/__init__.py &&
sudo bash tools/upgrade-0.1.6.sh
```

Сценарий проверяет версию, запускает офлайн тесты до остановки, сохраняет старый код и проверенную SQLite backup, при ошибке пытается вернуть код и прежнее состояние сервиса. Не заменяет рабочую БД, config, venv или unit, не скачивает зависимости.

Если App Events ещё не включён, после подтверждения работоспособности установленного helper 1.1.0:

```bash
cd ~/distros/homelab &&
sudo python3 htpc/install_app_events.py enable televk &&
sudo systemctl restart televk.service
```

Если flag уже включён, штатный upgrade сохраняет его — второй restart не нужен.
Включение выполняется только после теста транспорта до ntfy. Проверка:

```bash
sudo systemctl is-active televk.service
sudo systemctl show televk.service -p Environment --value | tr ' ' '\n' | grep -Fx HTPC_APP_EVENTS=1
sudo -u televk python3 -I /usr/local/libexec/htpc-app-events.py status televk
sudo -u htpc-events python3 -I /usr/local/libexec/htpc-events.py history
```

Проверь /status, /dlq, новый текст VK→TG и ответ TG→VK. При непустой DLQ
ожидается новый агрегированный DLQ event, включая failed notice. При пустой
здоровой очереди нет обязательного startup event. Не создавай искусственные
ошибки и не повторяй uncertain. /dismiss_dlq ID только после проверки
конкретного сообщения.

## Семантика

Два meta intent (queue и dlq), по одному неподтверждённому снимку на тип.
Повторяет стабильный ключ до локальной durable admission. После admission
передача/ntfy — ответственность установленного htpc-events. Изменения между
опросами могут объединяться. Сохраняет прежние Telegram notice, не создаёт
notice о notice. Переходы VK38/updates сохраняют прежний best-effort путь.
Не заменяет независимую проверку живости самого TeleVK/диска/watchdog.
При отключённом флаге не создаёт новые intent. Существующие intent сохраняются.

Отключить интеграцию (не удаляя outbox):
```bash
cd ~/distros/homelab &&
sudo python3 htpc/install_app_events.py disable televk &&
sudo systemctl restart televk.service
```

Откат кода: использовать точный каталог старого кода, напечатанный installer,
по процедуре docs/UPGRADE_0.1.5.md. Не восстанавливать старую SQLite
автоматически. Новые meta ключи не влияют на 0.1.5.

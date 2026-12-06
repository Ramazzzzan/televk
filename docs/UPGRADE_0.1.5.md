# TeleVK 0.1.5 — обновление и откат

Только для установленной и настроенной версии **0.1.4**. Не меняет SQLite
schema, токены, unit, зависимости, WAN/VPN и маршруты.

## Команда на HTPC (после подтверждения GitHub-коммита и успешного CI)

```bash
cd ~/televk/source
git pull --ff-only origin main
grep -Fx '__version__ = "0.1.5"' televk/__init__.py
sudo bash tools/upgrade-0.1.5.sh
sudo systemctl status televk.service --no-pager -l
```

Скрипт до остановки выполняет офлайн unittest и проверку синтаксиса через
установленный venv. После остановки сохраняет runtime в
`/opt/televk/.rollback/<UTC timestamp>/televk/` и создаёт
`/var/lib/televk/backups/bridge-before-0.1.5-<UTC timestamp>.sqlite3`
через `sqlite3.Connection.backup`. При неудачном копировании, `check` или
перезапуске пытается автоматически вернуть прежний **код**, не восстанавливая
старую БД. Сервис запускается, только если он работал перед обновлением.
Не выполняет `pip`, `/resync`, `/retry_dlq`, `/clear_dlq` и не меняет
существующий `HTPC_APP_EVENTS`.

Проверка:

```bash
sudo journalctl -u televk.service --since '5 minutes ago' --no-pager -n 100
```

В Telegram: `/status`, `/dlq`. Убедись, что старые pending VK→TG
начали отправляться, новый VK-текст/файл проходит, а ответ TG→VK работает.
Не повторай вручную старые uncertain без проверки доставки: возможен дубликат.
Для одного проверенного uncertain используй `/dismiss_dlq ID`, не
`/clear_dlq` (сбрасывает всю DLQ).

## Ручной откат кода

```bash
sudo systemctl stop televk
sudo ls -1 /opt/televk/.rollback
# Подставь точный каталог, выведенный upgrade-скриптом:
BACKUP=/opt/televk/.rollback/REPLACE_WITH_EXACT_TIMESTAMP
sudo test -f "$BACKUP/televk/__init__.py"
sudo cp -a "$BACKUP/televk/." /opt/televk/televk/
sudo chown -R root:root /opt/televk/televk
cd /opt/televk
sudo -u televk env PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m televk --config /etc/televk/config.json check
sudo systemctl start televk
```

БД не откатывай из snapshot автоматически: можно потерять уже доставленные
и принятые после обновления сообщения. Схема БД неизменна.

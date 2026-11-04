# TeleVK 0.1.4 — обновление и откат

**Запуск команд на рабочем HTPC требует отдельного решения владельца.** Сборка пакета сама по себе **ничего на сервере не меняет**.

## Комплектация

`televk-0.1.4-source.zip` — полный исходный код, тесты, документация и скрипт обновления. Python `wheelhouse/*.whl` не приложены: они закреплены и уже есть в текущем Git checkout TeleVK v0.1.3; без них нельзя проводить новую offline-установку. При `git`-обновлении существующего репозитория они остаются на месте. В ZIP также нет токенов, runtime config, приватной базы SQLite или секретов.

### При необходимости: собрать полностью автономный offline-архив

Если нужен именно **полный offline-дистрибутив с зависимостями**, распакуй исходный ZIP в отдельный чистый каталог и выполни в PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\tools\make-offline-bundle.ps1 `
  -SourceDir D:\temp\televk-0.1.4-source `
  -ExistingCheckout D:\temp\Projects\televk `
  -OutputZip D:\temp\televk-0.1.4-offline.zip
```

Скрипт берёт **только восемь** ранее закреплённых wheel-файлов из действующего Git checkout, проверяет их SHA-256 по release-манифесту и собирает новый ZIP. Никакие секреты или база в него не копируются. Запускай из распакованной копии релиза; PowerShell-сценарий не выполнялся в Linux-окружении сборки.

## 1. Проверка на Windows

1. Сохранить ZIP, проверить SHA-256 рядом с `televk-0.1.4-source.zip.sha256`.
2. Распаковать в отдельный каталог и убедиться, что в `televk/__init__.py` указана версия `0.1.4`.
3. В `D:\temp\Projects\televk` (копия GitHub): сначала `git status`, убедиться в отсутствии несохранённых изменений.
4. Скопировать в Git checkout файлы из ZIP, **не удаляя** существующие `wheelhouse/*.whl` и `wheelhouse/SHA256SUMS`. Обновлённые исходники можно коммитить после локальной проверки.
5. Запустить `python -m unittest discover -s tests -v` с доступными `httpx` и его зависимостями. Проверить, что `git diff --check` пуст.
6. `git add`, `git commit -m "TeleVK 0.1.4: queue hardening and VK38 recovery"`, `git push`.
7. GitHub Actions (Python 3.11 и 3.12) должен дать зелёный статус. Не продолжать, если тесты не прошли.

## 2. Обновление рабочего HTPC (только после явного решения)

```bash
cd ~/televk/source
git pull --ff-only
PYTHONDONTWRITEBYTECODE=1 /opt/televk/.venv/bin/python -m unittest discover -s tests -v
```

Если тесты прошли и git показывает ожидаемый commit, запустить скрипт из обновлённой копии:

```bash
cd ~/televk/source
sudo bash tools/upgrade-0.1.4.sh
```

Он останавливает сервис, делает онлайн-безопасную SQLite backup **после остановки** через stdlib `sqlite3.Connection.backup()`, сохраняет копию старых `.py` в `/opt/televk/.rollback/`, копирует новую версию в `/opt/televk`, выполняет `check` и запускает сервис, если тот работал до обновления. В самом скрипте нет `git pull`, `pip install`, `/resync`, `/retry_dlq` или `/clear_dlq`.

После запуска:

```bash
sudo systemctl status televk --no-pager
sudo journalctl -u televk --since '5 minutes ago' --no-pager
```

В Telegram: `/status`, `/dlq`; затем осторожно проверить исходящий текст (⚡), входящий VK-текст и фото. Не посылать тестовый запрос write-probe заново без необходимости.

## 3. Сохранность и откат

Перед копированием рабочая SQLite БД сохраняется под `/var/lib/televk/backups/bridge-before-0.1.4-*.sqlite3` (0600), а старые Python файлы — под `/opt/televk/.rollback/<timestamp>/televk/`.

Если новая версия не проходит проверку, скрипт останавливается с сообщением и **не запускает** новый сервис. Для отката:

```bash
sudo systemctl stop televk
# Выбери реально созданный каталог:
sudo ls -1 /opt/televk/.rollback
# Подставь timestamp из этого списка:
BACKUP="$(sudo find /opt/televk/.rollback -mindepth 1 -maxdepth 1 -type d | sort | tail -n 1)"
sudo test -f "$BACKUP/televk/__init__.py"
sudo cp -a "$BACKUP/televk/." /opt/televk/televk/
sudo chown -R root:root /opt/televk/televk
cd /opt/televk
sudo -u televk env PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m televk --config /etc/televk/config.json check
sudo systemctl start televk
```

Поскольку схема SQLite не меняется, **не следует автоматически откатывать базу**: она могла получить новые сообщения за время работы 0.1.4. Восстановление SQLite из snapshot — только отдельное осознанное действие, которое может потерять события после даты копии.

## 4. Инварианты

- Existing `dead/uncertain` не изменяются обновлением скрипта; startup `recover()` по-прежнему затрагивает только `running`.
- VK write-probe, `fcntl`, routes, topic binding, message formatting and commands not changed.
- Error 38 → retry same `pts`; error 907 → existing resync path unchanged.
- Logs never include private text, attachment URLs or auth tokens.

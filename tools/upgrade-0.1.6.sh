#!/usr/bin/env bash
# Explicit opt-in upgrade of an already configured TeleVK service.
# Does NOT download code, install dependencies or touch DLQ/cursors.
set -Eeuo pipefail
umask 077

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
DEST=/opt/televk
DB=/var/lib/televk/bridge.sqlite3
CONF=/etc/televk/config.json

if [[ $EUID -ne 0 ]]; then
  echo 'Run explicitly as root: sudo bash tools/upgrade-0.1.6.sh' >&2
  exit 1
fi
if [[ ! -f "$ROOT/televk/__init__.py" || ! -d "$DEST/.venv" || ! -f "$DB" || ! -f "$CONF" ]]; then
  echo 'Missing source, configured runtime or existing SQLite DB. Refusing.' >&2
  exit 1
fi
if ! grep -Fxq '__version__ = "0.1.6"' "$ROOT/televk/__init__.py"; then
  echo 'Source is not TeleVK 0.1.6; refusing.' >&2
  exit 1
fi
if ! grep -Fxq '__version__ = "0.1.5"' "$DEST/televk/__init__.py"; then
  echo 'Existing runtime is not TeleVK 0.1.5; review upgrade path manually.' >&2
  exit 1
fi

printf 'Verifying source Python syntax...\n'
PYTHONDONTWRITEBYTECODE=1 "$DEST/.venv/bin/python" - "$ROOT" <<'PY'
import ast, pathlib, sys
root = pathlib.Path(sys.argv[1])
for folder in ('televk', 'tests'):
    for p in (root / folder).glob('*.py'):
        ast.parse(p.read_text(encoding='utf-8'), filename=str(p))
print('Syntax OK')
PY

echo 'Running full offline unit test suite against source as the invoking user...'
if [[ -z "${SUDO_USER:-}" || "$SUDO_USER" == root ]]; then
  echo 'Run via sudo from the non-root checkout owner.' >&2
  exit 1
fi
(
  cd "$ROOT"
  runuser -u "$SUDO_USER" -- env PYTHONDONTWRITEBYTECODE=1 HTPC_APP_EVENTS=0 \
    "$DEST/.venv/bin/python" -m unittest discover -s tests -v
)

WAS_ACTIVE=0
if systemctl is-active --quiet televk; then
  WAS_ACTIVE=1
fi
# Restore the former service state even if the backup step fails.
trap 'rc=$?; trap - ERR; if [[ $WAS_ACTIVE -eq 1 ]]; then systemctl start televk || :; fi; exit "$rc"' ERR
printf 'Stopping TeleVK and draining service...\n'
systemctl stop televk
if systemctl is-active --quiet televk; then
  echo 'Service did not stop; refusing to copy code.' >&2
  exit 1
fi

TS="$(date -u +%Y%m%dT%H%M%SZ)"
ROLLBACK_DIR="$DEST/.rollback/$TS"
SQL_BACKUP="/var/lib/televk/backups/bridge-before-0.1.6-$TS.sqlite3"
install -d -o root -g root -m 0700 "$ROLLBACK_DIR" /var/lib/televk/backups
cp -a "$DEST/televk" "$ROLLBACK_DIR/televk"
printf 'Creating consistent SQLite backup: %s\n' "$SQL_BACKUP"
"$DEST/.venv/bin/python" - "$DB" "$SQL_BACKUP" <<'PY'
import os, sqlite3, sys
source, backup = sys.argv[1:]
read = sqlite3.connect('file:' + source + '?mode=ro', uri=True)
write = sqlite3.connect(backup)
try:
    read.backup(write)
finally:
    write.close()
    read.close()
os.chmod(backup, 0o600)
with sqlite3.connect('file:' + backup + '?mode=ro', uri=True) as check:
    if check.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise RuntimeError("SQLite backup quick_check failed")
PY

# Restore only code (never overwrite SQLite) on copy/check/start failure.
ROLLBACK_READY=1
rollback_on_error() {
  local rc=$?
  trap - ERR
  if [[ $ROLLBACK_READY -eq 1 ]]; then
    echo 'Upgrade failed; restoring previous runtime code (SQLite untouched)...' >&2
    systemctl stop televk || :
    cp -a "$ROLLBACK_DIR/televk/." "$DEST/televk/" || :
    if [[ $WAS_ACTIVE -eq 1 ]]; then systemctl start televk || :; fi
  fi
  exit "$rc"
}
trap rollback_on_error ERR

printf 'Copying TeleVK v0.1.6 runtime...\n'
for file in "$ROOT"/televk/*.py; do
  install -o root -g root -m 0644 "$file" "$DEST/televk/$(basename "$file")"
done
for file in README.md CHANGELOG.md; do
  install -o root -g root -m 0644 "$ROOT/$file" "$DEST/$file"
done
install -d -o root -g root -m 0755 "$DEST/docs" "$DEST/tests" "$DEST/tools"
for folder in docs tests tools; do
  for file in "$ROOT/$folder"/*; do
    [[ -f "$file" ]] || continue
    install -o root -g root -m 0644 "$file" "$DEST/$folder/$(basename "$file")"
  done
done

printf 'Checking runtime configuration without network calls...\n'
(
  cd "$DEST"
  sudo -u televk env PYTHONDONTWRITEBYTECODE=1 \
    "$DEST/.venv/bin/python" -m televk --config "$CONF" check
)

if [[ $WAS_ACTIVE -eq 1 ]]; then
  systemctl start televk
  systemctl is-active --quiet televk
  printf 'TeleVK v0.1.6 started.\n'
else
  printf 'Service was stopped before upgrade and remains stopped.\n'
fi
ROLLBACK_READY=0
trap - ERR
printf '\nOld code: %s\nSQLite backup: %s\n' "$ROLLBACK_DIR" "$SQL_BACKUP"
echo 'Rollback instructions: docs/UPGRADE_0.1.6.md'

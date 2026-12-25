#!/bin/sh
# Entrypoint du backend.
#
# Le volume nommé monté sur /data appartient à root lors de sa première
# création, alors que l'application tourne sous l'UID 1001 : SQLite ne
# peut pas y créer sa base (« unable to open database file »). Le
# conteneur démarre donc en root, ce script donne le répertoire de
# données à l'utilisateur applicatif, puis bascule sur cet utilisateur
# pour exécuter la commande : l'application ne tourne jamais en root.
# Un volume déjà corrigé (base existante, propriétaire 1001) n'est pas
# touché : les données sont préservées et le démarrage est inchangé.
set -e

APP_UID=1001
APP_GID=1001
DB_FILE="${DB_PATH:-/data/spark-analysis.db}"
DATA_DIR="$(dirname "$DB_FILE")"

if [ "$(id -u)" = "0" ]; then
    mkdir -p "$DATA_DIR"
    if [ "$(stat -c %u "$DATA_DIR")" != "$APP_UID" ]; then
        chown "$APP_UID:$APP_GID" "$DATA_DIR"
        # Fichiers déjà présents à la racine du répertoire (base créée
        # par un démarrage en root, journaux SQLite -wal/-shm) ; les
        # sous-répertoires (rapports montés en bind) ne sont pas touchés.
        find "$DATA_DIR" -maxdepth 1 -type f -exec chown "$APP_UID:$APP_GID" {} +
    fi
    exec setpriv --reuid="$APP_UID" --regid="$APP_GID" --clear-groups "$@"
fi

exec "$@"

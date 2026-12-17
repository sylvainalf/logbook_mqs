#!/bin/bash
set -e

echo "=== Installation automatique de logbook_mqs ==="

# 1. Création du dossier d'installation dans le répertoire courant
INSTALL_DIR="${PWD}/logbook_mqs"
mkdir -p "$INSTALL_DIR"

# 2. Téléchargement et extraction depuis GitHub
echo "Téléchargement du projet depuis GitHub..."
wget -qO /tmp/logbook_mqs.zip https://github.com/sylvainalf/logbook_mqs/archive/refs/heads/main.zip
unzip -qo /tmp/logbook_mqs.zip -d /tmp/
cp -rf /tmp/logbook_mqs-main/* "$INSTALL_DIR/"
rm -rf /tmp/logbook_mqs.zip /tmp/logbook_mqs-main

# 3. Dossier data avec droits complets (777) pour éviter les blocages d'écriture/suppression
cd "$INSTALL_DIR"
mkdir -p data
chmod -R 777 data

# 4. Choix du port d'accès (8091 par défaut)
read -p "Port d'accès web [8091] : " PORT
PORT=${PORT:-8091}
sed -i "s/\"[0-9]*:8088\"/\"${PORT}:8088\"/g" docker-compose.yml

# 5. Construction et lancement du conteneur
echo "Construction et démarrage du conteneur..."
docker compose up -d --build

echo ""
echo "=== Installation terminée ! ==="
echo "Accès web : http://IP_DE_TON_NAS:${PORT}"

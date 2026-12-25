# MELODI Storage Server (`melodi_storage_server`)

Module connecteur officiel de **MELODI ERP** enregistrant le serveur de stockage objet distribué S3 **Melodi Storage Server** dans `StorageServiceRegistry` et `app.storage`.

## Fonctionnalités

- **Intégration native `StorageInterface` & `StorageServiceRegistry`** :
  - Apparaît automatiquement dans **Paramètres → Stockage & Fichiers** (`/admin/base/settings#/storage`).
  - Compatible avec **Médiathèque (`melodi_media`)**, les widgets d’upload/téléchargement de gros fichiers (Go) et la migration inter-fournisseurs (`app.storage.transfer_file`).
- **Protocole S3 SigV4 complet (sans dépendance lourde)** :
  - Signature AWS Signature V4 (`Authorization` header + URLs pré-signées `UNSIGNED-PAYLOAD`).
  - **Upload Direct-to-Storage** (`presigned_put` multipart) ou **Proxy découpé** (`proxy_chunked`).
  - **Download direct 302** (`presigned_url`) ou **Streaming HTTP `Range` (`206`)**.
  - Exploration hiérarchique **`ListObjectsV2`** (`delimiter="/"`), création de dossiers (`create_folder`) et gestion de visibilité `public`/`private` (`set_visibility` via `x-amz-meta-visibility`).
- **Interface d’administration dédiée** (`/admin/melodi_storage_server`) :
  - Configuration en base (endpoint interne/public, bucket, région, préfixe racine, clés d’accès, modes d’upload/download, SSL).
  - Test de connexion en temps réel avec création automatique du bucket si absent et mesure de latence (`ping_ms`).

## Structure du module

```text
melodi_storage_server/
├── infos.json
├── config.py
├── module.py
├── models/
│   └── config_model.py
├── migrations/
│   └── 001_initial_config_table.py
├── services/
│   ├── sigv4.py
│   ├── s3_client.py
│   ├── storage_multipart.py
│   ├── storage_backend.py
│   └── config_service.py
├── controllers/
│   ├── api/config_api.py
│   └── web/admin_web.py
├── templates/spa/config_shell.html
├── static/spa/config/app.ts
├── langs/{fr,en}/{infos,messages}.json
└── tests/test_melodi_storage_server.py
```

## Permissions RBAC

- `melodi_storage_server.config:read` — Consulter la configuration Melodi Storage Server.
- `melodi_storage_server.config:write` — Modifier et tester la configuration Melodi Storage Server.

## Endpoints API

- `GET /api/melodi_storage_server/config` — Récupère la configuration (sans exposer `secret_key`).
- `POST /api/melodi_storage_server/config` — Valide, persiste et recharge le backend en mémoire.
- `POST /api/melodi_storage_server/test-connection` — Teste la connectivité S3 et crée le bucket si demandé.

## Vérification & Tests

Depuis la racine de MELODI ERP :

```bash
# Compilation TypeScript & vérification de types
npm run build:check

# Suite de tests unitaires du module
venv/bin/python -m unittest discover -s modules/melodi_storage_server/tests -v
```

## Branches Git

- `main` : branche principale stable
- `develop` : branche de développement courant

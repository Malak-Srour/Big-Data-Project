# config/

**Purpose:** configuration templates and service init scripts.
**Owner:** both (Malak: MinIO / pipeline settings, Zahraa: MongoDB / dashboard settings)

| File | What it is |
|---|---|
| `.env.example` | Template for all credentials and settings. Copy to the repo root: `cp config/.env.example .env`, then edit. **Never commit `.env`.** |
| `minio-init.sh` | Run by the one-shot `minio-init` service: creates bucket `cfpb` with prefixes `raw/ curated/ quarantine/ quality/ state/` (idempotent) |

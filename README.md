# Real-time Commerce Intelligence

Portfolio project: near-real-time event processing and customer analytics. Historical GA4 replay, UCI independent case study, and synthetic CDC are separate sources.

## Local quickstart
Requirements: Docker Desktop Linux engine / Compose, Git. Run `powershell -ExecutionPolicy RemoteSigned -File scripts/bootstrap.ps1` then `docker compose --profile core up -d --wait --wait-timeout 300`. Use `scripts/smoke.ps1` to check the services. Stop using `docker compose --profile core --profile cdc --profile observability down` (preserves volumes). Do not use `down -v` unless intentional data deletion.

Free-first: no paid cloud services or billing activation in current scope. Development services are not production-hardened.

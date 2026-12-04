# Security Policy

## Scope

This is a public portfolio demonstration using synthetic event records and optional local infrastructure. See [docs/security.md](docs/security.md) for the project-specific security and deployment guidance.

Do not commit real customer records, payment details, personal information, access tokens, passwords, cloud credentials or confidential datasets. Compose credentials are development defaults and must never be reused in a real environment.

Do not expose Kafka, MinIO, Spark, Airflow or other management ports to untrusted networks. The local Compose stack is not a hardened production deployment.

## Reporting a vulnerability

Do not disclose exploit details, secrets or sensitive data in a public issue. If GitHub private vulnerability reporting is enabled, use the repository Security tab. Otherwise, contact the maintainer privately through the GitHub profile with the affected component, impact and safe reproduction steps.

## Supported versions

Security fixes are applied to the latest code on the default branch. This repository is a reference implementation, not a managed production data platform.

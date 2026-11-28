# Security and responsible use

This repository is a public portfolio demonstration using synthetic retail event records.

- Never commit real customer data, payment details, access tokens or secrets.
- Compose credentials are development defaults and must not be reused in a real environment.
- Do not expose Kafka, MinIO or Spark management ports to untrusted networks.
- Use authentication, TLS, network segmentation, least-privilege access and secret management in real deployments.
- Apply retention limits and privacy controls to event data and identifiers.
- Validate message size, schema and producer identity at ingestion boundaries.
- Use dead-letter handling and audit logs for production message processing.

The optional Docker Compose configuration is for local development only. It is not a hardened or highly available deployment.

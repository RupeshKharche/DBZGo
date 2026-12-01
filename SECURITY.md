# Security Policy

## Supported versions

Only the latest release on `main` is supported.

## Reporting a vulnerability

Please report security issues privately via GitHub Security Advisories
(Security tab → "Report a vulnerability"). Do not open public issues for
security problems.

## Secrets

- Never commit credentials. Use environment variables or mounted secret files.
- The connector logs config with the password masked (`*******`).
- Run the container as a non-root user in production.
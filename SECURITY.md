# Security policy

## Supported versions

| Version | Security status |
| --- | --- |
| `0.3.x` alpha | Receives fixes during development; no production support |
| `0.2.x` and older | Unsupported |

PgViewKit will publish a stable-version support window before the first `1.0.0`
release. The project will not classify a native PostgreSQL CDC release as
production-supported until an unmodified Feldera runtime passes the documented
runtime, recovery, and provenance gates.

## Reporting a vulnerability

Report vulnerabilities through a [private GitHub security
advisory](https://github.com/goodhamgupta/pgviewset/security/advisories/new). Do
not publish credentials, proof-of-concept exploits, database contents, or
unredacted logs in a public issue.

Include:

- the affected PgViewKit, Feldera, PostgreSQL, and Python versions;
- the deployment and authentication configuration;
- reproduction steps with secrets removed;
- the expected and observed security boundary.

Maintainers will acknowledge the report, assess severity, and coordinate a fix
and disclosure. A release advisory will state affected versions, mitigations,
and upgrade instructions.

## Security boundary

PgViewKit does not provide an identity system. Applications must inject FastAPI
authentication and authorization before exposing its router. An explicit unsafe
opt-in is required for an unauthenticated router.

Operators own PostgreSQL and Feldera network access, TLS policy, credentials,
container trust, backups, and WAL capacity. PgViewKit must redact connection
secrets and reject runtime or source identity drift before serving reads.

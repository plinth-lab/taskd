# Security policy

Report suspected vulnerabilities privately to **contact@plinth-lab.com**.
Please include the package/version, impact, reproduction steps, and a minimal
example with credentials and personal data removed. Avoid public issues until
maintainers have had an opportunity to investigate and coordinate a fix.

Security fixes target the latest released version. Older releases have no
backport guarantee; upgrade before reporting a problem that is already fixed.

For taskd, set a strong `X-Taskd-Token` secret for non-loopback access and use
HTTPS or a trusted TLS reverse proxy. The Dashboard stores its token only in the
current tab session. Treat job handlers, shell commands and callback endpoints
as trusted deployment configuration.

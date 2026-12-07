Test-only certificates for mtls_test.rs (#360). Never use these keys outside tests.

- `ca.pem`, `ca2.pem`: two client CAs (P-256, valid 100 years from 2026-01-01).
- `writer`, `reader`, `nobody`: client certificates from `ca.pem` with the URI SANs
  `spiffe://awanfs.test/ns/app/sa/{writer,reader,nobody}` and extended key usage clientAuth.
- `expired`: the writer URI, valid only in 2020.
- `server_usage`: the writer URI with extended key usage serverAuth only.
- `writer_ca2`: the writer URI from `ca2.pem`.

- `server_ca.pem`, `server`: the server's CA and its certificate (localhost, 127.0.0.1,
  serverAuth). rustls refuses `../tls/cert.pem` (a self-signed CA) as a server certificate.

Generated with: `python3 gen.py .` (Python `cryptography`).

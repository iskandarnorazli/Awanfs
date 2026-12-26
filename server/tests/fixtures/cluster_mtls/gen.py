# Generates server/tests/fixtures/cluster_mtls (#897). Run: python3 gen.py <out_dir>
import sys
import ipaddress
import datetime as dt
from pathlib import Path
from cryptography import x509
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
NOW = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
LONG = (NOW, NOW + dt.timedelta(days=36500))


def gen_key():
    return ec.generate_private_key(ec.SECP256R1())


def write(name, cert, k=None):
    (out / f"{name}.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    if k is not None:
        (out / f"{name}.key").write_bytes(
            k.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )


def make_ca(cn):
    k = gen_key()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    c = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(k.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(LONG[0])
        .not_valid_after(LONG[1])
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False),
            critical=True,
        )
        .sign(k, hashes.SHA256())
    )
    return c, k


def make_peer_leaf(issuer, ik, cn, spiffe_uri):
    k = gen_key()
    san = [
        x509.UniformResourceIdentifier(spiffe_uri),
        x509.DNSName("localhost"),
        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
    ]
    c = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)]))
        .issuer_name(issuer.subject)
        .public_key(k.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(LONG[0])
        .not_valid_after(LONG[1])
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(True, False, False, False, False, False, False, False, False),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage(
                [ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]
            ),
            critical=False,
        )
        .add_extension(x509.SubjectAlternativeName(san), critical=False)
        .sign(ik, hashes.SHA256())
    )
    return c, k


ca1, ca1k = make_ca("awanfs cluster test CA")
ca_evil, ca_evilk = make_ca("awanfs untrusted CA")
write("ca", ca1)
write("untrusted_ca", ca_evil)

for i in (1, 2, 3):
    write(
        f"node{i}",
        *make_peer_leaf(ca1, ca1k, f"node{i}", f"spiffe://awanfs.test/cluster/node{i}"),
    )

write(
    "wrong_spiffe",
    *make_peer_leaf(ca1, ca1k, "rogue", "spiffe://evil.test/cluster/rogue"),
)
write(
    "untrusted_node",
    *make_peer_leaf(
        ca_evil, ca_evilk, "untrusted", "spiffe://awanfs.test/cluster/node99"
    ),
)
print("generated cluster_mtls fixtures in", out)

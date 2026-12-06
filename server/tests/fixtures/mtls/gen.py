# Generates server/tests/fixtures/mtls (#360). Run: python3 gen.py <out_dir>
import sys, ipaddress, datetime as dt
from pathlib import Path
from cryptography import x509
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

out = Path(sys.argv[1])
NOW = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
LONG = (NOW, NOW + dt.timedelta(days=36500))
PAST = (dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc), dt.datetime(2021, 1, 1, tzinfo=dt.timezone.utc))

def key():
    return ec.generate_private_key(ec.SECP256R1())

def write(name, cert, k=None):
    (out / f"{name}.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    if k is not None:
        (out / f"{name}.key").write_bytes(k.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))

def ca(cn):
    k = key()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    c = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(k.public_key())
         .serial_number(x509.random_serial_number()).not_valid_before(LONG[0]).not_valid_after(LONG[1])
         .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
         .add_extension(x509.KeyUsage(False, False, False, False, False, True, True, False, False), critical=True)
         .sign(k, hashes.SHA256()))
    return c, k

def leaf(issuer, ik, cn, uri, validity=LONG, eku=ExtendedKeyUsageOID.CLIENT_AUTH, san=None):
    k = key()
    c = (x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)]))
         .issuer_name(issuer.subject).public_key(k.public_key()).serial_number(x509.random_serial_number())
         .not_valid_before(validity[0]).not_valid_after(validity[1])
         .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
         .add_extension(x509.KeyUsage(True, False, False, False, False, False, False, False, False), critical=True)
         .add_extension(x509.ExtendedKeyUsage([eku]), critical=False)
         .add_extension(x509.SubjectAlternativeName(san or [x509.UniformResourceIdentifier(uri)]), critical=False)
         .sign(ik, hashes.SHA256()))
    return c, k

ca1, ca1k = ca("awanfs test client CA 1")
ca2, ca2k = ca("awanfs test client CA 2")
write("ca", ca1); write("ca2", ca2)
W = "spiffe://awanfs.test/ns/app/sa/writer"
R = "spiffe://awanfs.test/ns/app/sa/reader"
write("writer", *leaf(ca1, ca1k, "writer", W))
write("reader", *leaf(ca1, ca1k, "reader", R))
write("nobody", *leaf(ca1, ca1k, "nobody", "spiffe://awanfs.test/ns/app/sa/nobody"))
write("expired", *leaf(ca1, ca1k, "writer-expired", W, validity=PAST))
write("server_usage", *leaf(ca1, ca1k, "writer-server-usage", W, eku=ExtendedKeyUsageOID.SERVER_AUTH))
write("writer_ca2", *leaf(ca2, ca2k, "writer-ca2", W))

# The server's certificate, from its own CA: webpki (rustls' client) refuses a self-signed CA
# certificate as a server certificate, so ../tls/cert.pem cannot serve here.
sca, scak = ca("awanfs test server CA")
write("server_ca", sca)
write("server", *leaf(sca, scak, "localhost", None, eku=ExtendedKeyUsageOID.SERVER_AUTH,
                      san=[x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]))

//! #899: External KMS / HSM integration tests (out-of-process helper RPC over Unix/mTLS,
//! pure-Rust OASIS KMIP 2.1 over TLS 1.3 mTLS with AES-256-GCM and RFC 5649 AES-256-KWP,
//! bounded monotonic-TTL DEK lease cache with revocation epochs, double-tamper AAD negative
//! controls, lock-free async concurrency, startup fail-closed health checks, feature-gate
//! checks, `--profile production` local-file guard, `--sandbox` rules, and KMIP TTLV fuzzing).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use s3_server::startup::{check_with_kms_external_compiled, parse as parse_startup};

#[cfg(feature = "kms-external")]
use std::collections::HashMap;
#[cfg(feature = "kms-external")]
use std::net::SocketAddr;
#[cfg(feature = "kms-external")]
use std::sync::atomic::AtomicBool;
#[cfg(feature = "kms-external")]
use std::sync::Arc;
#[cfg(feature = "kms-external")]
use std::time::{Duration, Instant};

#[cfg(feature = "kms-external")]
use parking_lot::Mutex;
#[cfg(feature = "kms-external")]
use proptest::prelude::*;
#[cfg(feature = "kms-external")]
use reqwest::StatusCode;
#[cfg(feature = "kms-external")]
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
#[cfg(feature = "kms-external")]
use ring::rand::{SecureRandom, SystemRandom};
#[cfg(feature = "kms-external")]
use s3_server::bucket_config::{base64_decode, base64_encode};
#[cfg(feature = "kms-external")]
use s3_server::clock::ManualClock;
#[cfg(feature = "kms-external")]
use s3_server::kms::cache::{compute_dek_cache_key, CachedKmsProvider, DekLeaseCache, DekLeaseCacheConfig};
#[cfg(feature = "kms-external")]
use s3_server::kms::helper_rpc::{parse_helper_endpoint, HelperRpcConfig, HelperRpcKmsProvider};
#[cfg(feature = "kms-external")]
use s3_server::kms::kmip::{parse_kmip_endpoint, Kmip21Config, Kmip21KmsProvider, KmipCipherMode};
#[cfg(feature = "kms-external")]
use s3_server::kms::kmip_ttlv::{
    decode_item, encode_item, parse_frame_header, TtlvItem, BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING,
    BLOCK_CIPHER_MODE_GCM, OP_DECRYPT, OP_DISCOVER_VERSIONS, OP_ENCRYPT, OP_GET_ATTRIBUTES,
    OP_LOCATE, RESULT_REASON_CRYPTOGRAPHIC_FAILURE, RESULT_REASON_ILLEGAL_OPERATION,
    RESULT_REASON_ITEM_NOT_FOUND, RESULT_REASON_OPERATION_NOT_SUPPORTED,
    RESULT_STATUS_OPERATION_FAILED, RESULT_STATUS_SUCCESS, STATE_ACTIVE, STATE_DEACTIVATED,
    TAG_ACTIVATION_DATE, TAG_ATTRIBUTES, TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA,
    TAG_AUTHENTICATED_ENCRYPTION_TAG, TAG_BATCH_COUNT, TAG_BATCH_ITEM, TAG_BLOCK_CIPHER_MODE,
    TAG_CRYPTOGRAPHIC_PARAMETERS, TAG_DATA, TAG_IV_COUNTER_NONCE, TAG_IV_LENGTH, TAG_NAME,
    TAG_NAME_VALUE, TAG_OPERATION, TAG_PROTOCOL_VERSION, TAG_PROTOCOL_VERSION_MAJOR,
    TAG_PROTOCOL_VERSION_MINOR, TAG_REQUEST_PAYLOAD, TAG_RESPONSE_HEADER, TAG_RESPONSE_MESSAGE,
    TAG_RESPONSE_PAYLOAD, TAG_RESULT_MESSAGE, TAG_RESULT_REASON, TAG_RESULT_STATUS, TAG_STATE,
    TAG_TAG_LENGTH, TAG_UNIQUE_IDENTIFIER,
};
#[cfg(feature = "kms-external")]
use s3_server::kms::{KmsMetrics, KmsProviderError, SseKmsProvider};
#[cfg(feature = "kms-external")]
use s3_server::reactor::start_s3_reactor_with;
#[cfg(feature = "kms-external")]
use s3_server::sse::{
    sse_kms_wrap_aad_v3_digest, SseAttr, SseDek, SseObjectContext, HDR_SSE, HDR_SSE_KMS_CONTEXT,
    HDR_SSE_KMS_KEY_ID, SSE_KMS_PROVIDER_HELPER_RPC, SSE_KMS_PROVIDER_KMIP_2_1,
    SSE_KMS_WRAP_ALG_KMIP_AES256_GCM, SSE_KMS_WRAP_ALG_KMIP_AES256_KWP_AAD64,
};
#[cfg(feature = "kms-external")]
use s3_server::tls::{
    load_certified_key, load_client_verifier_from_pem, ClientCertMode, ReloadingCert,
    ReloadingServerCa,
};
#[cfg(feature = "kms-external")]
use s3_server::{AuthConfig, S3ServiceState, ServerHandle};
#[cfg(feature = "kms-external")]
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(feature = "kms-external")]
use tokio::net::TcpListener;
#[cfg(feature = "kms-external")]
use tokio_rustls::TlsAcceptor;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> std::io::Result<Self> {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "awanfs-kms-ext-test-{}-{}",
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p)?;
        Ok(Self(p))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn mtls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mtls")
        .join(name)
}

fn copy_fixture_0600(dir: &Path, name: &str) -> PathBuf {
    let dst = dir.join(name);
    std::fs::copy(mtls_fixture(name), &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    dst
}

#[cfg(feature = "kms-external")]
mod ext_support {
    use super::*;

    pub fn make_tls_server_acceptor(tls12_only: bool, client_ca_pem: &[u8]) -> TlsAcceptor {
        let tmp = TempDir::new().unwrap();
        let cert_p = copy_fixture_0600(tmp.path(), "server.pem");
        let key_p = copy_fixture_0600(tmp.path(), "server.key");
        let ck = load_certified_key(&cert_p, &key_p).unwrap();
        let verifier =
            load_client_verifier_from_pem(client_ca_pem, ClientCertMode::Required).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let versions: &[&rustls::SupportedProtocolVersion] = if tls12_only {
            &[&rustls::version::TLS12]
        } else {
            &[&rustls::version::TLS13]
        };
        let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(Arc::new(StaticCertResolver(Arc::new(ck))));
        cfg.alpn_protocols = Vec::new();
        TlsAcceptor::from(Arc::new(cfg))
    }

    #[derive(Debug)]
    struct StaticCertResolver(Arc<rustls::sign::CertifiedKey>);

    impl rustls::server::ResolvesServerCert for StaticCertResolver {
        fn resolve(
            &self,
            _hello: rustls::server::ClientHello<'_>,
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            Some(Arc::clone(&self.0))
        }
    }

    #[cfg(unix)]
    pub fn pseudo_bytes(len: usize, mut seed: u64) -> Vec<u8> {
        let mut out = vec![0u8; len];
        for b in &mut out {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *b = (seed >> 33) as u8;
        }
        out
    }

    #[cfg(unix)]
    pub fn sse_kms_xml(key_id: &str) -> String {
        format!(
            r#"<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>{}</KMSMasterKeyID></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>"#,
            key_id
        )
    }

    pub fn rand_bytes<const N: usize>() -> [u8; N] {
        let mut b = [0u8; N];
        SystemRandom::new().fill(&mut b).unwrap();
        b
    }

    const AES_SBOX: [u8; 256] = [
        0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab,
        0x76, 0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4,
        0x72, 0xc0, 0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71,
        0xd8, 0x31, 0x15, 0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2,
        0xeb, 0x27, 0xb2, 0x75, 0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6,
        0xb3, 0x29, 0xe3, 0x2f, 0x84, 0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb,
        0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf, 0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45,
        0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8, 0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5,
        0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2, 0xcd, 0x0c, 0x13, 0xec, 0x5f, 0x97, 0x44,
        0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73, 0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a,
        0x90, 0x88, 0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb, 0xe0, 0x32, 0x3a, 0x0a, 0x49,
        0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79, 0xe7, 0xc8, 0x37, 0x6d,
        0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08, 0xba, 0x78, 0x25,
        0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a, 0x70, 0x3e,
        0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e, 0xe1,
        0xf8, 0x98, 0x11, 0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
        0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb,
        0x16,
    ];

    const AES_INV_SBOX: [u8; 256] = [
        0x52, 0x09, 0x6a, 0xd5, 0x30, 0x36, 0xa5, 0x38, 0xbf, 0x40, 0xa3, 0x9e, 0x81, 0xf3, 0xd7,
        0xfb, 0x7c, 0xe3, 0x39, 0x82, 0x9b, 0x2f, 0xff, 0x87, 0x34, 0x8e, 0x43, 0x44, 0xc4, 0xde,
        0xe9, 0xcb, 0x54, 0x7b, 0x94, 0x32, 0xa6, 0xc2, 0x23, 0x3d, 0xee, 0x4c, 0x95, 0x0b, 0x42,
        0xfa, 0xc3, 0x4e, 0x08, 0x2e, 0xa1, 0x66, 0x28, 0xd9, 0x24, 0xb2, 0x76, 0x5b, 0xa2, 0x49,
        0x6d, 0x8b, 0xd1, 0x25, 0x72, 0xf8, 0xf6, 0x64, 0x86, 0x68, 0x98, 0x16, 0xd4, 0xa4, 0x5c,
        0xcc, 0x5d, 0x65, 0xb6, 0x92, 0x6c, 0x70, 0x48, 0x50, 0xfd, 0xed, 0xb9, 0xda, 0x5e, 0x15,
        0x46, 0x57, 0xa7, 0x8d, 0x9d, 0x84, 0x90, 0xd8, 0xab, 0x00, 0x8c, 0xbc, 0xd3, 0x0a, 0xf7,
        0xe4, 0x58, 0x05, 0xb8, 0xb3, 0x45, 0x06, 0xd0, 0x2c, 0x1e, 0x8f, 0xca, 0x3f, 0x0f, 0x02,
        0xc1, 0xaf, 0xbd, 0x03, 0x01, 0x13, 0x8a, 0x6b, 0x3a, 0x91, 0x11, 0x41, 0x4f, 0x67, 0xdc,
        0xea, 0x97, 0xf2, 0xcf, 0xce, 0xf0, 0xb4, 0xe6, 0x73, 0x96, 0xac, 0x74, 0x22, 0xe7, 0xad,
        0x35, 0x85, 0xe2, 0xf9, 0x37, 0xe8, 0x1c, 0x75, 0xdf, 0x6e, 0x47, 0xf1, 0x1a, 0x71, 0x1d,
        0x29, 0xc5, 0x89, 0x6f, 0xb7, 0x62, 0x0e, 0xaa, 0x18, 0xbe, 0x1b, 0xfc, 0x56, 0x3e, 0x4b,
        0xc6, 0xd2, 0x79, 0x20, 0x9a, 0xdb, 0xc0, 0xfe, 0x78, 0xcd, 0x5a, 0xf4, 0x1f, 0xdd, 0xa8,
        0x33, 0x88, 0x07, 0xc7, 0x31, 0xb1, 0x12, 0x10, 0x59, 0x27, 0x80, 0xec, 0x5f, 0x60, 0x51,
        0x7f, 0xa9, 0x19, 0xb5, 0x4a, 0x0d, 0x2d, 0xe5, 0x7a, 0x9f, 0x93, 0xc9, 0x9c, 0xef, 0xa0,
        0xe0, 0x3b, 0x4d, 0xae, 0x2a, 0xf5, 0xb0, 0xc8, 0xeb, 0xbb, 0x3c, 0x83, 0x53, 0x99, 0x61,
        0x17, 0x2b, 0x04, 0x7e, 0xba, 0x77, 0xd6, 0x26, 0xe1, 0x69, 0x14, 0x63, 0x55, 0x21, 0x0c,
        0x7d,
    ];

    fn gf_mul(mut a: u8, mut b: u8) -> u8 {
        let mut p = 0u8;
        for _ in 0..8 {
            if b & 1 != 0 {
                p ^= a;
            }
            let hi = a & 0x80;
            a <<= 1;
            if hi != 0 {
                a ^= 0x1b;
            }
            b >>= 1;
        }
        p
    }

    fn aes256_expand_key(key: &[u8; 32]) -> [[u8; 16]; 15] {
        let mut w = [0u32; 60];
        for i in 0..8 {
            w[i] = u32::from_be_bytes(key[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let rcon = [0x01u32, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40];
        for i in 8..60 {
            let mut temp = w[i - 1];
            if i % 8 == 0 {
                let b = temp.rotate_left(8).to_be_bytes();
                temp = u32::from_be_bytes([
                    AES_SBOX[b[0] as usize],
                    AES_SBOX[b[1] as usize],
                    AES_SBOX[b[2] as usize],
                    AES_SBOX[b[3] as usize],
                ]) ^ (rcon[i / 8 - 1] << 24);
            } else if i % 8 == 4 {
                let b = temp.to_be_bytes();
                temp = u32::from_be_bytes([
                    AES_SBOX[b[0] as usize],
                    AES_SBOX[b[1] as usize],
                    AES_SBOX[b[2] as usize],
                    AES_SBOX[b[3] as usize],
                ]);
            }
            w[i] = w[i - 8] ^ temp;
        }
        let mut rk = [[0u8; 16]; 15];
        for r in 0..15 {
            for j in 0..4 {
                rk[r][j * 4..j * 4 + 4].copy_from_slice(&w[r * 4 + j].to_be_bytes());
            }
        }
        rk
    }

    fn aes256_encrypt_block(rk: &[[u8; 16]; 15], input: [u8; 16]) -> [u8; 16] {
        let mut s = input;
        for i in 0..16 {
            s[i] ^= rk[0][i];
        }
        for (r, rk_round) in rk.iter().enumerate().skip(1) {
            for b in &mut s {
                *b = AES_SBOX[*b as usize];
            }
            s = [
                s[0], s[5], s[10], s[15], s[4], s[9], s[14], s[3], s[8], s[13], s[2], s[7], s[12],
                s[1], s[6], s[11],
            ];
            if r < 14 {
                for c in 0..4 {
                    let i = c * 4;
                    let (a0, a1, a2, a3) = (s[i], s[i + 1], s[i + 2], s[i + 3]);
                    s[i] = gf_mul(a0, 2) ^ gf_mul(a1, 3) ^ a2 ^ a3;
                    s[i + 1] = a0 ^ gf_mul(a1, 2) ^ gf_mul(a2, 3) ^ a3;
                    s[i + 2] = a0 ^ a1 ^ gf_mul(a2, 2) ^ gf_mul(a3, 3);
                    s[i + 3] = gf_mul(a0, 3) ^ a1 ^ a2 ^ gf_mul(a3, 2);
                }
            }
            for i in 0..16 {
                s[i] ^= rk_round[i];
            }
        }
        s
    }

    fn aes256_decrypt_block(rk: &[[u8; 16]; 15], input: [u8; 16]) -> [u8; 16] {
        let mut s = input;
        for i in 0..16 {
            s[i] ^= rk[14][i];
        }
        for r in (0..14).rev() {
            s = [
                s[0], s[13], s[10], s[7], s[4], s[1], s[14], s[11], s[8], s[5], s[2], s[15], s[12],
                s[9], s[6], s[3],
            ];
            for b in &mut s {
                *b = AES_INV_SBOX[*b as usize];
            }
            for i in 0..16 {
                s[i] ^= rk[r][i];
            }
            if r > 0 {
                for c in 0..4 {
                    let i = c * 4;
                    let (a0, a1, a2, a3) = (s[i], s[i + 1], s[i + 2], s[i + 3]);
                    s[i] = gf_mul(a0, 14) ^ gf_mul(a1, 11) ^ gf_mul(a2, 13) ^ gf_mul(a3, 9);
                    s[i + 1] = gf_mul(a0, 9) ^ gf_mul(a1, 14) ^ gf_mul(a2, 11) ^ gf_mul(a3, 13);
                    s[i + 2] = gf_mul(a0, 13) ^ gf_mul(a1, 9) ^ gf_mul(a2, 14) ^ gf_mul(a3, 11);
                    s[i + 3] = gf_mul(a0, 11) ^ gf_mul(a1, 13) ^ gf_mul(a2, 9) ^ gf_mul(a3, 14);
                }
            }
        }
        s
    }

    pub fn rfc5649_kwp_wrap(kek: &[u8; 32], plaintext: &[u8]) -> Vec<u8> {
        let rk = aes256_expand_key(kek);
        let mli = plaintext.len() as u32;
        let pad = (8 - (plaintext.len() % 8)) % 8;
        let mut padded = Vec::with_capacity(plaintext.len() + pad);
        padded.extend_from_slice(plaintext);
        padded.extend(std::iter::repeat_n(0u8, pad));
        let mut a = [0xA6u8, 0x59, 0x59, 0xA6, 0, 0, 0, 0];
        a[4..8].copy_from_slice(&mli.to_be_bytes());
        let n = padded.len() / 8;
        if n == 1 {
            let mut blk = [0u8; 16];
            blk[..8].copy_from_slice(&a);
            blk[8..16].copy_from_slice(&padded[..8]);
            return aes256_encrypt_block(&rk, blk).to_vec();
        }
        let mut r: Vec<[u8; 8]> = padded.as_chunks::<8>().0.to_vec();
        for j in 0..6u64 {
            for (i, ri) in r.iter_mut().enumerate() {
                let mut blk = [0u8; 16];
                blk[..8].copy_from_slice(&a);
                blk[8..16].copy_from_slice(ri);
                let b = aes256_encrypt_block(&rk, blk);
                let t = ((n as u64) * j + (i as u64) + 1).to_be_bytes();
                for k in 0..8 {
                    a[k] = b[k] ^ t[k];
                }
                ri.copy_from_slice(&b[8..16]);
            }
        }
        let mut out = Vec::with_capacity(8 + n * 8);
        out.extend_from_slice(&a);
        for chunk in r {
            out.extend_from_slice(&chunk);
        }
        out
    }

    pub fn rfc5649_kwp_unwrap(kek: &[u8; 32], ciphertext: &[u8]) -> Result<Vec<u8>, ()> {
        if ciphertext.len() < 16 || !ciphertext.len().is_multiple_of(8) {
            return Err(());
        }
        let rk = aes256_expand_key(kek);
        let n = ciphertext.len() / 8 - 1;
        let (a, flat) = if n == 1 {
            let b = aes256_decrypt_block(&rk, ciphertext.try_into().unwrap());
            let a: [u8; 8] = b[..8].try_into().unwrap();
            (a, b[8..16].to_vec())
        } else {
            let mut a: [u8; 8] = ciphertext[..8].try_into().unwrap();
            let mut r: Vec<[u8; 8]> = ciphertext[8..].as_chunks::<8>().0.to_vec();
            for j in (0..6u64).rev() {
                for i in (0..n).rev() {
                    let t = ((n as u64) * j + (i as u64) + 1).to_be_bytes();
                    let mut blk = [0u8; 16];
                    for k in 0..8 {
                        blk[k] = a[k] ^ t[k];
                    }
                    blk[8..16].copy_from_slice(&r[i]);
                    let b = aes256_decrypt_block(&rk, blk);
                    a.copy_from_slice(&b[..8]);
                    r[i].copy_from_slice(&b[8..16]);
                }
            }
            let mut flat = Vec::with_capacity(n * 8);
            for c in r {
                flat.extend_from_slice(&c);
            }
            (a, flat)
        };
        if a[..4] != [0xA6, 0x59, 0x59, 0xA6] {
            return Err(());
        }
        let mli = u32::from_be_bytes(a[4..8].try_into().unwrap()) as usize;
        let max_len = n * 8;
        let min_len = max_len.saturating_sub(7);
        if mli == 0 || mli < min_len || mli > max_len {
            return Err(());
        }
        if flat[mli..].iter().any(|&b| b != 0) {
            return Err(());
        }
        Ok(flat[..mli].to_vec())
    }

    #[derive(Clone)]
    pub struct HelperKeyEntry {
        pub versions: Vec<(String, [u8; 32])>,
        pub revoked: bool,
        pub disabled: bool,
        pub access_denied: bool,
    }

    pub struct MockHelperState {
        pub keys: HashMap<String, HelperKeyEntry>,
        pub lease_ttl_secs: u64,
        pub delay: Duration,
        pub unavailable: bool,
        pub skip_aad_verify: bool,
        pub bad_protocol_version: bool,
        pub inject_unknown_field: bool,
    }

    pub struct MockHelperDaemon {
        pub state: Arc<Mutex<MockHelperState>>,
        pub health_calls: Arc<AtomicU64>,
        pub key_exists_calls: Arc<AtomicU64>,
        pub wrap_calls: Arc<AtomicU64>,
        pub unwrap_calls: Arc<AtomicU64>,
        pub stop: Arc<AtomicBool>,
    }

    impl MockHelperDaemon {
        pub fn new(initial_keys: &[(&str, &str, [u8; 32])]) -> Arc<Self> {
            let mut map = HashMap::new();
            for &(kid, ver, raw) in initial_keys {
                map.insert(
                    kid.to_string(),
                    HelperKeyEntry {
                        versions: vec![(ver.to_string(), raw)],
                        revoked: false,
                        disabled: false,
                        access_denied: false,
                    },
                );
            }
            Arc::new(Self {
                state: Arc::new(Mutex::new(MockHelperState {
                    keys: map,
                    lease_ttl_secs: 60,
                    delay: Duration::ZERO,
                    unavailable: false,
                    skip_aad_verify: false,
                    bad_protocol_version: false,
                    inject_unknown_field: false,
                })),
                health_calls: Arc::new(AtomicU64::new(0)),
                key_exists_calls: Arc::new(AtomicU64::new(0)),
                wrap_calls: Arc::new(AtomicU64::new(0)),
                unwrap_calls: Arc::new(AtomicU64::new(0)),
                stop: Arc::new(AtomicBool::new(false)),
            })
        }

        #[cfg(unix)]
        pub fn rotate_key(&self, kid: &str, new_version: &str, raw: [u8; 32]) {
            let mut g = self.state.lock();
            g.keys
                .get_mut(kid)
                .unwrap()
                .versions
                .push((new_version.to_string(), raw));
        }

        pub fn revoke_key(&self, kid: &str) {
            self.state.lock().keys.get_mut(kid).unwrap().revoked = true;
        }

        pub fn set_access_denied(&self, kid: &str, v: bool) {
            self.state.lock().keys.get_mut(kid).unwrap().access_denied = v;
        }

        pub fn set_delay(&self, d: Duration) {
            self.state.lock().delay = d;
        }

        pub fn set_unavailable(&self, v: bool) {
            self.state.lock().unavailable = v;
        }

        pub fn set_skip_aad_verify(&self, v: bool) {
            self.state.lock().skip_aad_verify = v;
        }

        pub fn set_lease_ttl(&self, secs: u64) {
            self.state.lock().lease_ttl_secs = secs;
        }

        #[cfg(unix)]
        pub fn spawn_unix(self: &Arc<Self>, sock_path: PathBuf, mode: u32) {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::remove_file(&sock_path);
            let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
            std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(mode)).unwrap();
            let me = Arc::clone(self);
            tokio::spawn(async move {
                while !me.stop.load(Ordering::Relaxed) {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let handler = Arc::clone(&me);
                    tokio::spawn(async move {
                        handler.serve_stream(stream).await;
                    });
                }
            });
        }

        pub async fn spawn_mtls(
            self: &Arc<Self>,
            tls12_only: bool,
            client_ca_pem: Vec<u8>,
        ) -> SocketAddr {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let acceptor = make_tls_server_acceptor(tls12_only, &client_ca_pem);
            let me = Arc::clone(self);
            tokio::spawn(async move {
                while !me.stop.load(Ordering::Relaxed) {
                    let Ok((tcp, _)) = listener.accept().await else {
                        break;
                    };
                    let acc = acceptor.clone();
                    let handler = Arc::clone(&me);
                    tokio::spawn(async move {
                        if let Ok(tls) = acc.accept(tcp).await {
                            handler.serve_stream(tls).await;
                        }
                    });
                }
            });
            addr
        }

        async fn serve_stream<S: AsyncRead + AsyncWrite + Unpin>(&self, mut s: S) {
            loop {
                let mut len_buf = [0u8; 4];
                if s.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let n = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; n];
                if s.read_exact(&mut body).await.is_err() {
                    return;
                }
                let delay = self.state.lock().delay;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let resp = self.handle_req(req);
                let resp_bytes = serde_json::to_vec(&resp).unwrap();
                if s.write_all(&(resp_bytes.len() as u32).to_be_bytes())
                    .await
                    .is_err()
                {
                    return;
                }
                if s.write_all(&resp_bytes).await.is_err() {
                    return;
                }
                let _ = s.flush().await;
            }
        }

        fn handle_req(&self, req: serde_json::Value) -> serde_json::Value {
            let req_id = req["request_id"].as_u64().unwrap();
            let op = req["op"].as_str().unwrap();
            let st = self.state.lock();
            let proto_ver = if st.bad_protocol_version { 99 } else { 1 };
            let err = |code: &str, msg: &str| {
                serde_json::json!({
                    "protocol_version": proto_ver,
                    "request_id": req_id,
                    "op": "Error",
                    "code": code,
                    "message": msg,
                })
            };
            if st.unavailable {
                return err("Unavailable", "mock helper unavailable");
            }
            let mut resp = match op {
                "Health" => {
                    self.health_calls.fetch_add(1, Ordering::Relaxed);
                    serde_json::json!({
                        "protocol_version": proto_ver,
                        "request_id": req_id,
                        "op": "HealthOk",
                        "backend": "mock-helper",
                    })
                }
                "KeyExists" => {
                    self.key_exists_calls.fetch_add(1, Ordering::Relaxed);
                    let kid = req["key_id"].as_str().unwrap();
                    match st.keys.get(kid) {
                        None => serde_json::json!({
                            "protocol_version": proto_ver,
                            "request_id": req_id,
                            "op": "KeyExistsOk",
                            "exists": false,
                        }),
                        Some(k) if k.revoked => err("KeyRevoked", "key revoked"),
                        Some(k) if k.disabled => err("KeyDisabled", "key disabled"),
                        Some(k) if k.access_denied => err("AccessDenied", "denied"),
                        Some(_) => serde_json::json!({
                            "protocol_version": proto_ver,
                            "request_id": req_id,
                            "op": "KeyExistsOk",
                            "exists": true,
                        }),
                    }
                }
                "WrapDek" => {
                    self.wrap_calls.fetch_add(1, Ordering::Relaxed);
                    let kid = req["key_id"].as_str().unwrap();
                    let dek = base64_decode(req["plaintext_dek_b64"].as_str().unwrap()).unwrap();
                    let aad = base64_decode(req["aad_b64"].as_str().unwrap()).unwrap();
                    match st.keys.get(kid) {
                        None => err("KeyNotFound", "missing key"),
                        Some(k) if k.revoked => err("KeyRevoked", "key revoked"),
                        Some(k) if k.disabled => err("KeyDisabled", "key disabled"),
                        Some(k) if k.access_denied => err("AccessDenied", "denied"),
                        Some(k) => {
                            let (ver, kek) = k.versions.last().unwrap();
                            let iv = rand_bytes::<12>();
                            let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, kek).unwrap());
                            let mut buf = dek;
                            let aad_slice: &[u8] = if st.skip_aad_verify { &[] } else { &aad };
                            key.seal_in_place_append_tag(
                                Nonce::assume_unique_for_key(iv),
                                Aad::from(aad_slice),
                                &mut buf,
                            )
                            .unwrap();
                            serde_json::json!({
                                "protocol_version": proto_ver,
                                "request_id": req_id,
                                "op": "WrapDekOk",
                                "key_version": ver,
                                "wrap_iv_b64": base64_encode(&iv),
                                "wrapped_dek_b64": base64_encode(&buf),
                                "lease_ttl_secs": st.lease_ttl_secs,
                            })
                        }
                    }
                }
                "UnwrapDek" => {
                    self.unwrap_calls.fetch_add(1, Ordering::Relaxed);
                    let kid = req["key_id"].as_str().unwrap();
                    let ver = req["key_version"].as_str().unwrap();
                    let iv = base64_decode(req["wrap_iv_b64"].as_str().unwrap()).unwrap();
                    let wrapped = base64_decode(req["wrapped_dek_b64"].as_str().unwrap()).unwrap();
                    let aad = base64_decode(req["aad_b64"].as_str().unwrap()).unwrap();
                    match st.keys.get(kid) {
                        None => err("KeyNotFound", "missing key"),
                        Some(k) if k.revoked => err("KeyRevoked", "key revoked"),
                        Some(k) if k.disabled => err("KeyDisabled", "key disabled"),
                        Some(k) if k.access_denied => err("AccessDenied", "denied"),
                        Some(k) => {
                            let Some((_, kek)) = k.versions.iter().find(|(v, _)| v == ver) else {
                                return err("KeyNotFound", "version missing");
                            };
                            let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, kek).unwrap());
                            let mut buf = wrapped;
                            let iv_arr: [u8; 12] = iv.try_into().unwrap();
                            let aad_slice: &[u8] = if st.skip_aad_verify { &[] } else { &aad };
                            match key.open_in_place(
                                Nonce::assume_unique_for_key(iv_arr),
                                Aad::from(aad_slice),
                                &mut buf,
                            ) {
                                Ok(plain) => serde_json::json!({
                                    "protocol_version": proto_ver,
                                    "request_id": req_id,
                                    "op": "UnwrapDekOk",
                                    "plaintext_dek_b64": base64_encode(plain),
                                    "lease_ttl_secs": st.lease_ttl_secs,
                                }),
                                Err(_) => err("AuthTagMismatch", "GCM tag/AAD mismatch"),
                            }
                        }
                    }
                }
                _ => err("InvalidRequest", "unknown op"),
            };
            if st.inject_unknown_field {
                resp.as_object_mut()
                    .unwrap()
                    .insert("smuggled_field".to_string(), serde_json::json!(true));
            }
            resp
        }
    }

    #[derive(Clone)]
    pub struct KmipKeyVersion {
        pub uuid: String,
        pub name: String,
        pub state: u32,
        pub activation_date: i64,
        pub kek: [u8; 32],
    }

    pub struct MockKmipState {
        pub keys: Vec<KmipKeyVersion>,
        pub advertise_2_1: bool,
        pub skip_aad_verify: bool,
    }

    pub struct MockKmipServer {
        pub state: Arc<Mutex<MockKmipState>>,
        pub discover_calls: Arc<AtomicU64>,
        pub locate_calls: Arc<AtomicU64>,
        pub encrypt_calls: Arc<AtomicU64>,
        pub decrypt_calls: Arc<AtomicU64>,
        pub stop: Arc<AtomicBool>,
    }

    impl MockKmipServer {
        pub fn new(initial: Vec<KmipKeyVersion>) -> Arc<Self> {
            Arc::new(Self {
                state: Arc::new(Mutex::new(MockKmipState {
                    keys: initial,
                    advertise_2_1: true,
                    skip_aad_verify: false,
                })),
                discover_calls: Arc::new(AtomicU64::new(0)),
                locate_calls: Arc::new(AtomicU64::new(0)),
                encrypt_calls: Arc::new(AtomicU64::new(0)),
                decrypt_calls: Arc::new(AtomicU64::new(0)),
                stop: Arc::new(AtomicBool::new(false)),
            })
        }

        pub async fn spawn_mtls(
            self: &Arc<Self>,
            tls12_only: bool,
            client_ca_pem: Vec<u8>,
        ) -> SocketAddr {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let acceptor = make_tls_server_acceptor(tls12_only, &client_ca_pem);
            let me = Arc::clone(self);
            tokio::spawn(async move {
                while !me.stop.load(Ordering::Relaxed) {
                    let Ok((tcp, _)) = listener.accept().await else {
                        break;
                    };
                    let acc = acceptor.clone();
                    let handler = Arc::clone(&me);
                    tokio::spawn(async move {
                        if let Ok(mut tls) = acc.accept(tcp).await {
                            loop {
                                let mut hdr = [0u8; 8];
                                if tls.read_exact(&mut hdr).await.is_err() {
                                    return;
                                }
                                let Ok((_, _, total)) = parse_frame_header(&hdr) else {
                                    return;
                                };
                                let mut raw = vec![0u8; total];
                                raw[..8].copy_from_slice(&hdr);
                                if total > 8 && tls.read_exact(&mut raw[8..]).await.is_err() {
                                    return;
                                }
                                let req = decode_item(&raw).unwrap();
                                let resp = handler.handle_kmip(&req);
                                let mut out = Vec::new();
                                encode_item(&resp, &mut out).unwrap();
                                if tls.write_all(&out).await.is_err() {
                                    return;
                                }
                                let _ = tls.flush().await;
                            }
                        }
                    });
                }
            });
            addr
        }

        fn handle_kmip(&self, req: &TtlvItem) -> TtlvItem {
            let batch = req.find(TAG_BATCH_ITEM).unwrap();
            let op = batch.find(TAG_OPERATION).and_then(TtlvItem::as_enum).unwrap();
            let payload = batch.find(TAG_REQUEST_PAYLOAD).unwrap();
            let st = self.state.lock();

            let ok_resp = |fields: Vec<TtlvItem>| {
                TtlvItem::structure(
                    TAG_RESPONSE_MESSAGE,
                    vec![
                        TtlvItem::structure(
                            TAG_RESPONSE_HEADER,
                            vec![
                                TtlvItem::structure(
                                    TAG_PROTOCOL_VERSION,
                                    vec![
                                        TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                                        TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                                    ],
                                ),
                                TtlvItem::integer(TAG_BATCH_COUNT, 1),
                            ],
                        ),
                        TtlvItem::structure(
                            TAG_BATCH_ITEM,
                            vec![
                                TtlvItem::enumeration(TAG_OPERATION, op),
                                TtlvItem::enumeration(TAG_RESULT_STATUS, RESULT_STATUS_SUCCESS),
                                TtlvItem::structure(TAG_RESPONSE_PAYLOAD, fields),
                            ],
                        ),
                    ],
                )
            };
            let err_resp = |reason: u32, msg: &str| {
                TtlvItem::structure(
                    TAG_RESPONSE_MESSAGE,
                    vec![
                        TtlvItem::structure(
                            TAG_RESPONSE_HEADER,
                            vec![
                                TtlvItem::structure(
                                    TAG_PROTOCOL_VERSION,
                                    vec![
                                        TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                                        TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                                    ],
                                ),
                                TtlvItem::integer(TAG_BATCH_COUNT, 1),
                            ],
                        ),
                        TtlvItem::structure(
                            TAG_BATCH_ITEM,
                            vec![
                                TtlvItem::enumeration(TAG_OPERATION, op),
                                TtlvItem::enumeration(
                                    TAG_RESULT_STATUS,
                                    RESULT_STATUS_OPERATION_FAILED,
                                ),
                                TtlvItem::enumeration(TAG_RESULT_REASON, reason),
                                TtlvItem::text(TAG_RESULT_MESSAGE, msg),
                            ],
                        ),
                    ],
                )
            };

            match op {
                OP_DISCOVER_VERSIONS => {
                    self.discover_calls.fetch_add(1, Ordering::Relaxed);
                    let versions = if st.advertise_2_1 {
                        vec![TtlvItem::structure(
                            TAG_PROTOCOL_VERSION,
                            vec![
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                            ],
                        )]
                    } else {
                        vec![TtlvItem::structure(
                            TAG_PROTOCOL_VERSION,
                            vec![
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 1),
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 4),
                            ],
                        )]
                    };
                    ok_resp(versions)
                }
                OP_LOCATE => {
                    self.locate_calls.fetch_add(1, Ordering::Relaxed);
                    let name = payload
                        .find(TAG_ATTRIBUTES)
                        .and_then(|a| a.find(TAG_NAME))
                        .and_then(|n| n.find(TAG_NAME_VALUE))
                        .and_then(TtlvItem::as_text)
                        .unwrap_or("");
                    let hits: Vec<TtlvItem> = st
                        .keys
                        .iter()
                        .filter(|k| k.name == name)
                        .map(|k| TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()))
                        .collect();
                    ok_resp(hits)
                }
                OP_GET_ATTRIBUTES => {
                    let uid = payload
                        .find(TAG_UNIQUE_IDENTIFIER)
                        .and_then(TtlvItem::as_text)
                        .unwrap_or("");
                    let Some(k) = st.keys.iter().find(|k| k.uuid == uid) else {
                        return err_resp(RESULT_REASON_ITEM_NOT_FOUND, "not found");
                    };
                    ok_resp(vec![
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()),
                        TtlvItem::structure(
                            TAG_ATTRIBUTES,
                            vec![
                                TtlvItem::enumeration(TAG_STATE, k.state),
                                TtlvItem::datetime(TAG_ACTIVATION_DATE, k.activation_date),
                            ],
                        ),
                    ])
                }
                OP_ENCRYPT => {
                    self.encrypt_calls.fetch_add(1, Ordering::Relaxed);
                    let uid = payload
                        .find(TAG_UNIQUE_IDENTIFIER)
                        .and_then(TtlvItem::as_text)
                        .unwrap_or("");
                    let Some(k) = st.keys.iter().find(|k| k.uuid == uid) else {
                        return err_resp(RESULT_REASON_ITEM_NOT_FOUND, "not found");
                    };
                    if k.state != STATE_ACTIVE {
                        return err_resp(RESULT_REASON_ILLEGAL_OPERATION, "key not active");
                    }
                    let params = payload.find(TAG_CRYPTOGRAPHIC_PARAMETERS).unwrap();
                    let mode = params
                        .find(TAG_BLOCK_CIPHER_MODE)
                        .and_then(TtlvItem::as_enum)
                        .unwrap();
                    let data = payload.find(TAG_DATA).and_then(TtlvItem::as_bytes).unwrap();
                    match mode {
                        BLOCK_CIPHER_MODE_GCM => {
                            assert_eq!(params.find(TAG_IV_LENGTH).and_then(TtlvItem::as_i32), Some(96));
                            assert_eq!(params.find(TAG_TAG_LENGTH).and_then(TtlvItem::as_i32), Some(16));
                            let aad = payload
                                .find(TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA)
                                .and_then(TtlvItem::as_bytes)
                                .unwrap_or(&[]);
                            let iv = rand_bytes::<12>();
                            let key =
                                LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &k.kek).unwrap());
                            let mut buf = data.to_vec();
                            let aad_slice: &[u8] = if st.skip_aad_verify { &[] } else { aad };
                            let tag = key
                                .seal_in_place_separate_tag(
                                    Nonce::assume_unique_for_key(iv),
                                    Aad::from(aad_slice),
                                    &mut buf,
                                )
                                .unwrap();
                            ok_resp(vec![
                                TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()),
                                TtlvItem::bytes(TAG_DATA, buf),
                                TtlvItem::bytes(TAG_IV_COUNTER_NONCE, iv.to_vec()),
                                TtlvItem::bytes(
                                    TAG_AUTHENTICATED_ENCRYPTION_TAG,
                                    tag.as_ref().to_vec(),
                                ),
                            ])
                        }
                        BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING => {
                            let wrapped = rfc5649_kwp_wrap(&k.kek, data);
                            ok_resp(vec![
                                TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()),
                                TtlvItem::bytes(TAG_DATA, wrapped),
                            ])
                        }
                        _ => err_resp(RESULT_REASON_OPERATION_NOT_SUPPORTED, "unsupported mode"),
                    }
                }
                OP_DECRYPT => {
                    self.decrypt_calls.fetch_add(1, Ordering::Relaxed);
                    let uid = payload
                        .find(TAG_UNIQUE_IDENTIFIER)
                        .and_then(TtlvItem::as_text)
                        .unwrap_or("");
                    let Some(k) = st.keys.iter().find(|k| k.uuid == uid) else {
                        return err_resp(RESULT_REASON_ITEM_NOT_FOUND, "not found");
                    };
                    if k.state == STATE_DEACTIVATED {
                        return err_resp(RESULT_REASON_ILLEGAL_OPERATION, "key deactivated");
                    }
                    let params = payload.find(TAG_CRYPTOGRAPHIC_PARAMETERS).unwrap();
                    let mode = params
                        .find(TAG_BLOCK_CIPHER_MODE)
                        .and_then(TtlvItem::as_enum)
                        .unwrap();
                    let data = payload.find(TAG_DATA).and_then(TtlvItem::as_bytes).unwrap();
                    match mode {
                        BLOCK_CIPHER_MODE_GCM => {
                            let iv = payload
                                .find(TAG_IV_COUNTER_NONCE)
                                .and_then(TtlvItem::as_bytes)
                                .unwrap();
                            let tag = payload
                                .find(TAG_AUTHENTICATED_ENCRYPTION_TAG)
                                .and_then(TtlvItem::as_bytes)
                                .unwrap();
                            let aad = payload
                                .find(TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA)
                                .and_then(TtlvItem::as_bytes)
                                .unwrap_or(&[]);
                            let key =
                                LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &k.kek).unwrap());
                            let mut buf = Vec::with_capacity(data.len() + tag.len());
                            buf.extend_from_slice(data);
                            buf.extend_from_slice(tag);
                            let iv_arr: [u8; 12] = iv.try_into().unwrap();
                            let aad_slice: &[u8] = if st.skip_aad_verify { &[] } else { aad };
                            match key.open_in_place(
                                Nonce::assume_unique_for_key(iv_arr),
                                Aad::from(aad_slice),
                                &mut buf,
                            ) {
                                Ok(plain) => ok_resp(vec![
                                    TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()),
                                    TtlvItem::bytes(TAG_DATA, plain.to_vec()),
                                ]),
                                Err(_) => {
                                    err_resp(RESULT_REASON_CRYPTOGRAPHIC_FAILURE, "GCM auth failed")
                                }
                            }
                        }
                        BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING => {
                            match rfc5649_kwp_unwrap(&k.kek, data) {
                                Ok(plain) => ok_resp(vec![
                                    TtlvItem::text(TAG_UNIQUE_IDENTIFIER, k.uuid.clone()),
                                    TtlvItem::bytes(TAG_DATA, plain),
                                ]),
                                Err(()) => {
                                    err_resp(RESULT_REASON_CRYPTOGRAPHIC_FAILURE, "KWP unwrap failed")
                                }
                            }
                        }
                        _ => err_resp(RESULT_REASON_OPERATION_NOT_SUPPORTED, "unsupported mode"),
                    }
                }
                _ => err_resp(RESULT_REASON_OPERATION_NOT_SUPPORTED, "unsupported op"),
            }
        }
    }

    pub async fn start_server_with_kms(
        dir: &Path,
        provider: Option<Arc<dyn SseKmsProvider>>,
    ) -> (ServerHandle, String, Arc<S3ServiceState>) {
        let mut state = S3ServiceState::try_with_data_dir(dir).unwrap();
        state.auth = AuthConfig {
            allow_anonymous: true,
            credentials: None,
        };
        state.sse_kms_provider = provider;
        state
            .multipart
            .enforce_min_part_size
            .store(false, Ordering::SeqCst);
        let state = Arc::new(state);
        let handle =
            start_s3_reactor_with("127.0.0.1:0".parse().unwrap(), Arc::clone(&state), None)
                .await
                .unwrap();
        let base = format!("http://{}", handle.local_addr);
        (handle, base, state)
    }
}

#[cfg(feature = "kms-external")]
use ext_support::*;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| (*x).to_string()).collect()
}

// =============================================================================
// 1. Feature gate, CLI/env validation, production profile & sandbox rules
// =============================================================================

#[test]
fn kms_feature_gate_and_cli_validation() {
    let dir = TempDir::new().unwrap();
    let ca = copy_fixture_0600(dir.path(), "server_ca.pem");
    let cert = copy_fixture_0600(dir.path(), "writer.pem");
    let key = copy_fixture_0600(dir.path(), "writer.key");

    // 1. Default build (!kms_external_compiled) refuses helper-rpc and kmip with clear message.
    for prov in ["helper-rpc", "kmip"] {
        let opts = parse_startup(s(&[
            "--allow-anonymous",
            "--sse-kms-provider",
            prov,
            "--sse-kms-endpoint",
            "127.0.0.1:5696",
        ]));
        let rep = check_with_kms_external_compiled(&opts, false);
        assert!(
            rep.errors
                .iter()
                .any(|p| p.setting == "sse-kms-provider" && p.message.contains("--features kms-external")),
            "expected feature-gate refusal for {}, got: {:?}",
            prov,
            rep.errors
        );
    }

    // 2. Compiled with kms-external: valid KMIP config with all flags passes check().
    #[cfg(feature = "kms-external")]
    {
        let ok_kmip = parse_startup(s(&[
            "--allow-anonymous",
            "--sse-kms-provider",
            "kmip",
            "--sse-kms-endpoint",
            "127.0.0.1:5696",
            "--sse-kms-tls-ca",
            ca.to_str().unwrap(),
            "--sse-kms-tls-cert",
            cert.to_str().unwrap(),
            "--sse-kms-tls-key",
            key.to_str().unwrap(),
            "--sse-kms-tls-server-name",
            "localhost",
            "--sse-kms-kmip-cipher",
            "aes-kwp",
            "--sse-kms-timeout",
            "2500ms",
            "--sse-kms-max-concurrency",
            "32",
            "--sse-kms-cache-ttl",
            "30s",
            "--sse-kms-cache-max-entries",
            "1024",
        ]));
        let rep = check_with_kms_external_compiled(&ok_kmip, true);
        assert!(rep.errors.is_empty(), "expected clean kmip check, got: {:?}", rep.errors);

        // 3. Plaintext tcp:// / http:// endpoints are rejected fail-closed.
        for bad_ep in ["tcp://127.0.0.1:8080", "http://127.0.0.1:8080", "unix://relative.sock"] {
            let opts = parse_startup(s(&[
                "--allow-anonymous",
                "--sse-kms-provider",
                "helper-rpc",
                "--sse-kms-endpoint",
                bad_ep,
            ]));
            let rep = check_with_kms_external_compiled(&opts, true);
            assert!(
                rep.errors.iter().any(|p| p.setting == "sse-kms-endpoint"),
                "expected endpoint rejection for {}, got: {:?}",
                bad_ep,
                rep.errors
            );
        }
    }
    #[cfg(not(feature = "kms-external"))]
    {
        let _ = (&cert, &key);
    }

    // 4. Out-of-bounds timeout / concurrency / cache / cipher / keys-file conflict are rejected.
    let bad_bounds = parse_startup(s(&[
        "--allow-anonymous",
        "--sse-kms-provider",
        "kmip",
        "--sse-kms-keys-file",
        ca.to_str().unwrap(),
        "--sse-kms-kmip-cipher",
        "des-ecb",
        "--sse-kms-timeout",
        "10ms",
        "--sse-kms-max-concurrency",
        "0",
        "--sse-kms-cache-ttl",
        "600s",
        "--sse-kms-cache-max-entries",
        "99999",
    ]));
    let rep = check_with_kms_external_compiled(&bad_bounds, true);
    let settings: Vec<&str> = rep.errors.iter().map(|p| p.setting).collect();
    for expected in [
        "sse-kms-provider",
        "sse-kms-kmip-cipher",
        "sse-kms-timeout",
        "sse-kms-max-concurrency",
        "sse-kms-cache-ttl",
        "sse-kms-cache-max-entries",
    ] {
        assert!(
            settings.contains(&expected),
            "missing error for {}, got: {:?}",
            expected,
            rep.errors
        );
    }
}

#[cfg(not(feature = "kms-external"))]
#[test]
fn kms_default_build_binary_refuses_external_providers_exit_2() {
    let bin = env!("CARGO_BIN_EXE_awanfs");
    for prov in ["helper-rpc", "kmip"] {
        let out = Command::new(bin)
            .args([
                "--port",
                "0",
                "--allow-anonymous",
                "--sse-kms-provider",
                prov,
                "--sse-kms-endpoint",
                "127.0.0.1:5696",
            ])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "default build must exit 2 for --sse-kms-provider {}, stderr={}",
            prov,
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--features kms-external"),
            "stderr must explain --features kms-external, got: {}",
            stderr
        );
    }
}

#[test]
fn kms_production_profile_and_sandbox_rules() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let ca = copy_fixture_0600(dir.path(), "server_ca.pem");
    let cert = copy_fixture_0600(dir.path(), "server.pem");
    let key = copy_fixture_0600(dir.path(), "server.key");
    let client_cert = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key = copy_fixture_0600(dir.path(), "writer.key");
    let kms_toml = dir.path().join("kms.toml");
    std::fs::write(
        &kms_toml,
        "[keys]\nkey-1 = \"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20\"\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&kms_toml, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    // Production profile refuses local-file SSE-KMS by default, allows with explicit override.
    let bin = env!("CARGO_BIN_EXE_awanfs");
    let strong_secret = "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo";
    let refused = Command::new(bin)
        .args([
            "check-config",
            "--profile",
            "production",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--sse-kms-keys-file",
            kms_toml.to_str().unwrap(),
        ])
        .env("AWANFS_ACCESS_KEY", "prod-ak")
        .env("AWANFS_SECRET_KEY", strong_secret)
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(2));
    let out = String::from_utf8_lossy(&refused.stdout);
    assert!(
        out.contains("--sse-kms-allow-local-file-in-production"),
        "expected production local-file refusal, got: {}",
        out
    );

    let allowed_override = Command::new(bin)
        .args([
            "check-config",
            "--profile",
            "production",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--sse-kms-keys-file",
            kms_toml.to_str().unwrap(),
            "--sse-kms-allow-local-file-in-production",
        ])
        .env("AWANFS_ACCESS_KEY", "prod-ak")
        .env("AWANFS_SECRET_KEY", strong_secret)
        .output()
        .unwrap();
    assert_eq!(
        allowed_override.status.code(),
        Some(0),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&allowed_override.stdout),
        String::from_utf8_lossy(&allowed_override.stderr)
    );

    // Production profile accepts external KMIP when compiled with kms-external, and exits 2
    // with --features kms-external guidance on default builds.
    let kmip_check = Command::new(bin)
        .args([
            "check-config",
            "--profile",
            "production",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--sse-kms-provider",
            "kmip",
            "--sse-kms-endpoint",
            "127.0.0.1:5696",
            "--sse-kms-tls-ca",
            ca.to_str().unwrap(),
            "--sse-kms-tls-cert",
            client_cert.to_str().unwrap(),
            "--sse-kms-tls-key",
            client_key.to_str().unwrap(),
        ])
        .env("AWANFS_ACCESS_KEY", "prod-ak")
        .env("AWANFS_SECRET_KEY", strong_secret)
        .output()
        .unwrap();
    if cfg!(feature = "kms-external") {
        assert_eq!(
            kmip_check.status.code(),
            Some(0),
            "stdout: {}",
            String::from_utf8_lossy(&kmip_check.stdout)
        );
    } else {
        assert_eq!(kmip_check.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&kmip_check.stdout).contains("--features kms-external"));
    }

    // Sandbox plan checks: allows unix:// and literal IP endpoints, refuses DNS hostnames.
    let p_unix = s3_server::sandbox::plan(
        &s(&[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--sse-kms-provider",
            "helper-rpc",
            "--sse-kms-endpoint",
            "unix:///run/awanfs/kms.sock",
        ]),
        |_| None,
    )
    .unwrap();
    assert_eq!(p_unix.unix_sockets, vec![PathBuf::from("/run/awanfs/kms.sock")]);

    let p_ip = s3_server::sandbox::plan(
        &s(&[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--sse-kms-provider",
            "kmip",
            "--sse-kms-endpoint",
            "127.0.0.1:5696",
            "--sse-kms-tls-ca",
            ca.to_str().unwrap(),
            "--sse-kms-tls-cert",
            client_cert.to_str().unwrap(),
            "--sse-kms-tls-key",
            client_key.to_str().unwrap(),
        ]),
        |_| None,
    )
    .unwrap();
    assert!(p_ip.read_files.contains(&ca));
    assert!(p_ip.read_files.contains(&client_cert));
    assert!(p_ip.read_files.contains(&client_key));

    let p_dns = s3_server::sandbox::plan(
        &s(&[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--sse-kms-provider",
            "kmip",
            "--sse-kms-endpoint",
            "hsm.corp.internal:5696",
        ]),
        |_| None,
    );
    assert!(p_dns.unwrap_err().contains("non-IP KMS endpoint"));
}

// =============================================================================
// 2. Helper RPC over unix:// E2E: buffered, >4 MiB streamed, HEAD zero-RPC,
//    CopyObject, Multipart + UploadPartCopy, KEK rotation, restart, & perms
// =============================================================================

#[cfg(all(unix, feature = "kms-external"))]
#[tokio::test]
async fn kms_helper_rpc_unix_e2e_streamed_copy_multipart_rotation_restart_and_perms() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let sock = dir.path().join("helper.sock");

    let daemon = MockHelperDaemon::new(&[("ext-key-1", "v1", [0x11; 32])]);
    daemon.set_lease_ttl(0); // Exercise real helper RPCs directly for exact call counts.
    daemon.spawn_unix(sock.clone(), 0o600);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let endpoint = parse_helper_endpoint(
        &format!("unix://{}", sock.display()),
        None,
        false,
    )
    .unwrap();
    let provider: Arc<dyn SseKmsProvider> = Arc::new(
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint,
            timeout: Duration::from_secs(5),
            max_concurrency: 16,
            tls_cert: None,
            tls_ca: None,
        })
        .unwrap(),
    );
    provider.health_check().await.unwrap();
    assert_eq!(daemon.health_calls.load(Ordering::Relaxed), 1);

    let (handle, base, state) = start_server_with_kms(&data_dir, Some(Arc::clone(&provider))).await;
    let c = reqwest::Client::new();
    assert_eq!(
        c.put(format!("{}/ext-bkt", base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // PutBucketEncryption checks KeyExists on external helper.
    assert_eq!(
        c.put(format!("{}/ext-bkt?encryption", base))
            .body(sse_kms_xml("missing-ext-key"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        c.put(format!("{}/ext-bkt?encryption", base))
            .body(sse_kms_xml("ext-key-1"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Reserved "awanfs:" encryption context key is refused with 400 InvalidArgument.
    let bad_ctx = base64_encode(br#"{"awanfs:spoof":"1"}"#);
    assert_eq!(
        c.put(format!("{}/ext-bkt/bad-ctx", base))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, "ext-key-1")
            .header(HDR_SSE_KMS_CONTEXT, &bad_ctx)
            .body("secret")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    // Buffered PUT (explicit + custom context) and >4 MiB streamed PUT (bucket default).
    let good_ctx = base64_encode(br#"{"tenant":"acme"}"#);
    let small_plain = b"SUPER_SECRET_HELPER_RPC_PLAINTEXT_V1".to_vec();
    let put1 = c
        .put(format!("{}/ext-bkt/small", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "ext-key-1")
        .header(HDR_SSE_KMS_CONTEXT, &good_ctx)
        .body(small_plain.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put1.status(), StatusCode::OK);
    assert_eq!(put1.headers()[HDR_SSE], "aws:kms");
    assert_eq!(put1.headers()[HDR_SSE_KMS_KEY_ID], "ext-key-1");

    // >4 MiB streamed PUT (5 MiB) using bucket default KMS!
    let big_plain = pseudo_bytes(5 * 1024 * 1024 + 137, 0xCAFE_BABE);
    let put_big = c
        .put(format!("{}/ext-bkt/big-stream", base))
        .header("content-length", big_plain.len().to_string())
        .body(big_plain.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_big.status(), StatusCode::OK);
    assert_eq!(put_big.headers()[HDR_SSE], "aws:kms");

    // HEAD performs ZERO external unwrap_dek RPCs!
    let unwraps_before_head = daemon.unwrap_calls.load(Ordering::Relaxed);
    let head = c
        .head(format!("{}/ext-bkt/small", base))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()[HDR_SSE], "aws:kms");
    assert_eq!(head.headers()[HDR_SSE_KMS_KEY_ID], "ext-key-1");
    assert_eq!(
        daemon.unwrap_calls.load(Ordering::Relaxed),
        unwraps_before_head,
        "HeadObject must not invoke external unwrap_dek"
    );

    // Full GET + Range GET on both buffered and streamed objects.
    let got_small = c
        .get(format!("{}/ext-bkt/small", base))
        .send()
        .await
        .unwrap();
    assert_eq!(got_small.status(), StatusCode::OK);
    assert_eq!(got_small.bytes().await.unwrap().as_ref(), small_plain.as_slice());

    let got_big_range = c
        .get(format!("{}/ext-bkt/big-stream", base))
        .header("Range", "bytes=4194300-4194350")
        .send()
        .await
        .unwrap();
    assert_eq!(got_big_range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        got_big_range.bytes().await.unwrap().as_ref(),
        &big_plain[4194300..=4194350]
    );

    // CopyObject KMS -> KMS.
    let copy_res = c
        .put(format!("{}/ext-bkt/copied", base))
        .header("x-amz-copy-source", "/ext-bkt/small")
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "ext-key-1")
        .send()
        .await
        .unwrap();
    assert_eq!(copy_res.status(), StatusCode::OK);
    assert_eq!(
        c.get(format!("{}/ext-bkt/copied", base))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        small_plain.as_slice()
    );

    // Multipart upload (UploadPart + UploadPartCopy + CompleteMultipartUpload).
    let init_xml = c
        .post(format!("{}/ext-bkt/mp-obj?uploads", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "ext-key-1")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let uid = init_xml
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();
    let p1_bytes = b"part-one-helper-kms-payload-".to_vec();
    let p1_etag = c
        .put(format!(
            "{}/ext-bkt/mp-obj?partNumber=1&uploadId={}",
            base, uid
        ))
        .body(p1_bytes.clone())
        .send()
        .await
        .unwrap()
        .headers()["etag"]
        .to_str()
        .unwrap()
        .to_string();
    let p2_xml = c
        .put(format!(
            "{}/ext-bkt/mp-obj?partNumber=2&uploadId={}",
            base, uid
        ))
        .header("x-amz-copy-source", "/ext-bkt/small")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let p2_etag = p2_xml
        .split("<ETag>")
        .nth(1)
        .unwrap()
        .split("</ETag>")
        .next()
        .unwrap()
        .replace("&quot;", "\"");
    let comp_body = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        p1_etag, p2_etag
    );
    let comp_res = c
        .post(format!("{}/ext-bkt/mp-obj?uploadId={}", base, uid))
        .body(comp_body)
        .send()
        .await
        .unwrap();
    assert_eq!(comp_res.status(), StatusCode::OK);
    let mut expected_mp = p1_bytes;
    expected_mp.extend_from_slice(&small_plain);
    assert_eq!(
        c.get(format!("{}/ext-bkt/mp-obj", base))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        expected_mp.as_slice()
    );

    // KEK rotation: rotate ext-key-1 from v1 -> v2, write new object, verify both v1 & v2 read.
    daemon.rotate_key("ext-key-1", "v2", [0x22; 32]);
    let v2_plain = b"ROTATED_KEK_V2_OBJECT_PAYLOAD".to_vec();
    assert_eq!(
        c.put(format!("{}/ext-bkt/rotated-v2", base))
            .body(v2_plain.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Verify plaintext never appears on disk.
    let mut disk_bytes = Vec::new();
    for entry in std::fs::read_dir(&data_dir).unwrap() {
        let p = entry.unwrap().path();
        if p.extension().and_then(|e| e.to_str()) == Some("dat") {
            disk_bytes.extend_from_slice(&std::fs::read(&p).unwrap());
        }
    }
    assert!(
        !disk_bytes
            .windows(small_plain.len())
            .any(|w| w == small_plain.as_slice()),
        "plaintext leaked to volume .dat file!"
    );

    // Metrics endpoint emits awanfs_kms_* counters.
    let metrics = s3_server::s3_api::render_metrics(&state);
    assert!(metrics.contains("awanfs_kms_requests_total{op=\"wrap\",outcome=\"ok\"}"));
    assert!(metrics.contains("awanfs_kms_requests_total{op=\"unwrap\",outcome=\"ok\"}"));

    // Restart server from disk and verify ALL objects (v1, v2, streamed >4 MiB, multipart) survive!
    let _ = handle.shutdown_gracefully(Duration::from_secs(5)).await;
    drop(state);
    let (handle2, base2, _state2) =
        start_server_with_kms(&data_dir, Some(Arc::clone(&provider))).await;
    assert_eq!(
        c.get(format!("{}/ext-bkt/small", base2))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        small_plain.as_slice()
    );
    assert_eq!(
        c.get(format!("{}/ext-bkt/rotated-v2", base2))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        v2_plain.as_slice()
    );
    assert_eq!(
        c.get(format!("{}/ext-bkt/big-stream", base2))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        big_plain.as_slice()
    );
    assert_eq!(
        c.get(format!("{}/ext-bkt/mp-obj", base2))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        expected_mp.as_slice()
    );
    let _ = handle2.shutdown_gracefully(Duration::from_secs(5)).await;

    // Unix socket permission enforcement: 0666 always refused, 0660 refused without allow_group
    // and accepted with allow_group = true.
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o666)).unwrap();
        let strict_prov = HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(&format!("unix://{}", sock.display()), None, false)
                .unwrap(),
            timeout: Duration::from_secs(2),
            max_concurrency: 4,
            tls_cert: None,
            tls_ca: None,
        })
        .unwrap();
        assert!(matches!(
            strict_prov.health_check().await,
            Err(KmsProviderError::Unavailable { .. })
        ));

        std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o660)).unwrap();
        assert!(matches!(
            strict_prov.health_check().await,
            Err(KmsProviderError::Unavailable { .. })
        ));

        let group_prov = HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(&format!("unix://{}", sock.display()), None, true)
                .unwrap(),
            timeout: Duration::from_secs(2),
            max_concurrency: 4,
            tls_cert: None,
            tls_ca: None,
        })
        .unwrap();
        group_prov.health_check().await.unwrap();
    }
    daemon.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 3. Helper RPC over TLS 1.3 mTLS + TLS 1.2 downgrade, bad cert/CA, & wire checks
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_helper_rpc_mtls_and_adversarial_tls_wire_checks() {
    let dir = TempDir::new().unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let wrong_ca_p = copy_fixture_0600(dir.path(), "ca2.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let bad_client_cert_p = copy_fixture_0600(dir.path(), "writer_ca2.pem");
    let bad_client_key_p = copy_fixture_0600(dir.path(), "writer_ca2.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    let daemon = MockHelperDaemon::new(&[("mtls-key", "v1", [0x33; 32])]);
    let addr = daemon.spawn_mtls(false, client_ca_pem.clone()).await;

    let make_prov = |addr: SocketAddr, ca_p: &Path, cert_p: &Path, key_p: &Path| {
        let ep = parse_helper_endpoint(&format!("mtls://{}", addr), Some("localhost"), false).unwrap();
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: ep,
            timeout: Duration::from_secs(3),
            max_concurrency: 8,
            tls_cert: Some(ReloadingCert::open(cert_p, key_p).unwrap()),
            tls_ca: Some(ReloadingServerCa::open(ca_p).unwrap()),
        })
        .unwrap()
    };

    // Valid TLS 1.3 mTLS wrap/unwrap succeeds.
    let prov = make_prov(addr, &server_ca_p, &client_cert_p, &client_key_p);
    prov.health_check().await.unwrap();
    let dek = SseDek::from_raw([0xAB; 32]);
    let aad = [0xCD; 32];
    let env = prov.wrap_dek("mtls-key", &dek, &aad, "{}").await.unwrap();
    let (unwrapped, _) = prov
        .unwrap_dek(
            "mtls-key",
            &env.key_version,
            env.wrap_alg,
            &env.wrap_iv,
            &env.wrapped_dek,
            &aad,
            "{}",
        )
        .await
        .unwrap();
    assert_eq!(unwrapped.raw_bytes(), dek.raw_bytes());

    // Unknown JSON field in helper response -> ProtocolError (deny_unknown_fields).
    daemon.state.lock().inject_unknown_field = true;
    assert!(matches!(
        prov.health_check().await,
        Err(KmsProviderError::ProtocolError { .. })
    ));
    daemon.state.lock().inject_unknown_field = false;

    // Protocol version mismatch -> ProtocolError.
    daemon.state.lock().bad_protocol_version = true;
    assert!(matches!(
        prov.health_check().await,
        Err(KmsProviderError::ProtocolError { .. })
    ));
    daemon.state.lock().bad_protocol_version = false;

    // Wrong client certificate (signed by ca2, not ca) -> handshake refused!
    let bad_client = make_prov(addr, &server_ca_p, &bad_client_cert_p, &bad_client_key_p);
    assert!(matches!(
        bad_client.health_check().await,
        Err(KmsProviderError::Unavailable { .. })
    ));

    // Wrong server CA -> handshake refused!
    let bad_ca = make_prov(addr, &wrong_ca_p, &client_cert_p, &client_key_p);
    assert!(matches!(
        bad_ca.health_check().await,
        Err(KmsProviderError::Unavailable { .. })
    ));

    // TLS 1.2-only server -> refused fail-closed (client enforces TLS 1.3 only)!
    let tls12_daemon = MockHelperDaemon::new(&[("mtls-key", "v1", [0x33; 32])]);
    let tls12_addr = tls12_daemon.spawn_mtls(true, client_ca_pem).await;
    let tls12_client = make_prov(tls12_addr, &server_ca_p, &client_cert_p, &client_key_p);
    assert!(matches!(
        tls12_client.health_check().await,
        Err(KmsProviderError::Unavailable { .. })
    ));

    daemon.stop.store(true, Ordering::Relaxed);
    tls12_daemon.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 4. KMIP 2.1 over TLS 1.3 mTLS: AES-256-GCM + RFC 5649 AES-256-KWP,
//    mixed-cipher restart, KEK rotation by ActivationDate, DiscoverVersions check
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_kmip21_mtls_aes_gcm_and_aes_kwp_mixed_cipher_restart_and_rotation() {
    // Verify RFC 5649 §6 KAT vector (192-bit KEK uses 256-bit here: verify self-consistency + tamper failure).
    let k = [0x42u8; 32];
    let pt64 = [0x99u8; 64];
    let ct72 = rfc5649_kwp_wrap(&k, &pt64);
    assert_eq!(ct72.len(), 72);
    assert_eq!(rfc5649_kwp_unwrap(&k, &ct72).unwrap(), pt64);
    let mut tampered = ct72.clone();
    tampered[0] ^= 0x01;
    assert_eq!(rfc5649_kwp_unwrap(&k, &tampered), Err(()));

    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    let kmip_srv = MockKmipServer::new(vec![KmipKeyVersion {
        uuid: "kmip-uuid-v1".to_string(),
        name: "prod-kek".to_string(),
        state: STATE_ACTIVE,
        activation_date: 1_700_000_000,
        kek: [0x51; 32],
    }]);
    let kmip_addr = kmip_srv.spawn_mtls(false, client_ca_pem).await;

    let make_kmip = |cipher: KmipCipherMode| -> Arc<dyn SseKmsProvider> {
        let (host, port, sni) =
            parse_kmip_endpoint(&kmip_addr.to_string(), Some("localhost")).unwrap();
        Arc::new(
            Kmip21KmsProvider::new(Kmip21Config {
                host,
                port,
                server_name: sni,
                cipher,
                timeout: Duration::from_secs(5),
                max_concurrency: 16,
                tls_cert: ReloadingCert::open(&client_cert_p, &client_key_p).unwrap(),
                tls_ca: ReloadingServerCa::open(&server_ca_p).unwrap(),
                default_lease_ttl_secs: 0,
            })
            .unwrap(),
        )
    };

    // DiscoverVersions fails closed when server only advertises KMIP 1.4.
    kmip_srv.state.lock().advertise_2_1 = false;
    let gcm_prov = make_kmip(KmipCipherMode::AesGcm);
    assert!(matches!(
        gcm_prov.health_check().await,
        Err(KmsProviderError::ProtocolError { .. })
    ));
    kmip_srv.state.lock().advertise_2_1 = true;
    gcm_prov.health_check().await.unwrap();

    // Start server in aes-gcm mode (wrap_alg = 1).
    let (h1, base1, _) = start_server_with_kms(&data_dir, Some(Arc::clone(&gcm_prov))).await;
    let c = reqwest::Client::new();
    assert_eq!(
        c.put(format!("{}/kmip-bkt", base1))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let gcm_plain_v1 = b"KMIP_AES_GCM_OBJECT_V1".to_vec();
    let r1 = c
        .put(format!("{}/kmip-bkt/gcm-v1", base1))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "prod-kek")
        .body(gcm_plain_v1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    // Rotate KEK in KMIP: add newer Active UUID with higher ActivationDate.
    kmip_srv.state.lock().keys.push(KmipKeyVersion {
        uuid: "kmip-uuid-v2".to_string(),
        name: "prod-kek".to_string(),
        state: STATE_ACTIVE,
        activation_date: 1_800_000_000,
        kek: [0x52; 32],
    });
    let gcm_plain_v2 = b"KMIP_AES_GCM_ROTATED_V2".to_vec();
    assert_eq!(
        c.put(format!("{}/kmip-bkt/gcm-v2", base1))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, "prod-kek")
            .body(gcm_plain_v2.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // HEAD triggers zero KMIP Decrypt RPCs.
    let dec_before_head = kmip_srv.decrypt_calls.load(Ordering::Relaxed);
    let head = c
        .head(format!("{}/kmip-bkt/gcm-v2", base1))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()[HDR_SSE], "aws:kms");
    assert_eq!(kmip_srv.decrypt_calls.load(Ordering::Relaxed), dec_before_head);

    // Shutdown and restart in aes-kwp mode (wrap_alg = 2) against the SAME data dir!
    let _ = h1.shutdown_gracefully(Duration::from_secs(5)).await;
    let kwp_prov = make_kmip(KmipCipherMode::AesKwp);
    let (h2, base2, _) = start_server_with_kms(&data_dir, Some(Arc::clone(&kwp_prov))).await;

    let kwp_plain = b"KMIP_RFC5649_AES_KWP_OBJECT".to_vec();
    assert_eq!(
        c.put(format!("{}/kmip-bkt/kwp-v2", base2))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, "prod-kek")
            .body(kwp_plain.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // ALL 3 objects (old GCM v1, rotated GCM v2, new KWP v2) decrypt cleanly!
    for (k, expected) in [
        ("gcm-v1", &gcm_plain_v1),
        ("gcm-v2", &gcm_plain_v2),
        ("kwp-v2", &kwp_plain),
    ] {
        let got = c
            .get(format!("{}/kmip-bkt/{}", base2, k))
            .send()
            .await
            .unwrap();
        assert_eq!(got.status(), StatusCode::OK, "GET {} failed", k);
        assert_eq!(got.bytes().await.unwrap().as_ref(), expected.as_slice());
    }

    let _ = h2.shutdown_gracefully(Duration::from_secs(5)).await;
    kmip_srv.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 5. Double-tamper AAD & provider_kind mismatch + explicit negative controls
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_double_tamper_aad_and_provider_mismatch_with_negative_control() {
    let dir = TempDir::new().unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    // Helper RPC mTLS provider
    let helper = MockHelperDaemon::new(&[("k1", "v1", [0x61; 32])]);
    let helper_addr = helper.spawn_mtls(false, client_ca_pem.clone()).await;
    let helper_prov: Arc<dyn SseKmsProvider> = Arc::new(
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(
                &format!("mtls://{}", helper_addr),
                Some("localhost"),
                false,
            )
            .unwrap(),
            timeout: Duration::from_secs(5),
            max_concurrency: 8,
            tls_cert: Some(ReloadingCert::open(&client_cert_p, &client_key_p).unwrap()),
            tls_ca: Some(ReloadingServerCa::open(&server_ca_p).unwrap()),
        })
        .unwrap(),
    );

    // KMIP 2.1 provider (both GCM and KWP)
    let kmip = MockKmipServer::new(vec![KmipKeyVersion {
        uuid: "u1".to_string(),
        name: "k1".to_string(),
        state: STATE_ACTIVE,
        activation_date: 1_700_000_000,
        kek: [0x62; 32],
    }]);
    let kmip_addr = kmip.spawn_mtls(false, client_ca_pem).await;
    let (kh, kp, ksni) = parse_kmip_endpoint(&kmip_addr.to_string(), Some("localhost")).unwrap();
    let kmip_gcm: Arc<dyn SseKmsProvider> = Arc::new(
        Kmip21KmsProvider::new(Kmip21Config {
            host: kh.clone(),
            port: kp,
            server_name: ksni.clone(),
            cipher: KmipCipherMode::AesGcm,
            timeout: Duration::from_secs(5),
            max_concurrency: 8,
            tls_cert: ReloadingCert::open(&client_cert_p, &client_key_p).unwrap(),
            tls_ca: ReloadingServerCa::open(&server_ca_p).unwrap(),
            default_lease_ttl_secs: 0,
        })
        .unwrap(),
    );
    let kmip_kwp: Arc<dyn SseKmsProvider> = Arc::new(
        Kmip21KmsProvider::new(Kmip21Config {
            host: kh,
            port: kp,
            server_name: ksni,
            cipher: KmipCipherMode::AesKwp,
            timeout: Duration::from_secs(5),
            max_concurrency: 8,
            tls_cert: ReloadingCert::open(&client_cert_p, &client_key_p).unwrap(),
            tls_ca: ReloadingServerCa::open(&server_ca_p).unwrap(),
            default_lease_ttl_secs: 0,
        })
        .unwrap(),
    );

    let dek = SseDek::from_raw([0x77; 32]);
    let ctx_a = SseObjectContext::new(1, "key-a", 10);
    let ctx_b = SseObjectContext::new(1, "key-b", 10);
    let nonce_prefix = [1, 2, 3, 4, 5, 6, 7, 8];

    // Cross-key relocation tamper check for Helper RPC, KMIP AES-GCM, AND KMIP AES-KWP:
    // Wrap under key-a's AAD, then attempt to unwrap under key-b's object context so the
    // external KMS / KMIP cryptographic AAD check MUST fire!
    for (label, prov, pkind) in [
        ("helper-rpc", Arc::clone(&helper_prov), SSE_KMS_PROVIDER_HELPER_RPC),
        ("kmip-gcm", Arc::clone(&kmip_gcm), SSE_KMS_PROVIDER_KMIP_2_1),
        ("kmip-kwp", Arc::clone(&kmip_kwp), SSE_KMS_PROVIDER_KMIP_2_1),
    ] {
        let aad_a = sse_kms_wrap_aad_v3_digest(&ctx_a, 0, &nonce_prefix, pkind, "", "k1", "{}").unwrap();
        let env = prov.wrap_dek("k1", &dek, &aad_a, "{}").await.unwrap();

        let relocated = SseAttr::new_ssekms_v3_from_envelope(
            false,
            false,
            nonce_prefix,
            32,
            env.provider_kind,
            env.wrap_alg,
            env.key_version.clone(),
            env.wrap_iv.clone(),
            env.wrapped_dek.clone(),
            "k1".to_string(),
            "{}".to_string(),
        )
        .unwrap();

        let metrics = KmsMetrics::default();
        let err = s3_server::kms::authorize_read_sse_async(
            Some(&relocated),
            None,
            None,
            Some(&prov),
            &metrics,
            &ctx_b,
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, 403, "{} cross-key relocation must return 403", label);
        assert_eq!(
            err.code, "KMS.InvalidCiphertextException",
            "{} cross-key relocation code mismatch",
            label
        );
        assert_eq!(
            metrics.auth_failures_total(),
            1,
            "{} must increment awanfs_kms_auth_failures_total",
            label
        );
    }

    // Negative control: disable AAD verification on helper mock -> exact same relocated
    // unwrap now succeeds (proving external cryptographic AAD verification caught the attack!).
    let aad_a = sse_kms_wrap_aad_v3_digest(
        &ctx_a,
        0,
        &nonce_prefix,
        SSE_KMS_PROVIDER_HELPER_RPC,
        "",
        "k1",
        "{}",
    )
    .unwrap();
    helper.set_skip_aad_verify(true);
    let env_nc = helper_prov.wrap_dek("k1", &dek, &aad_a, "{}").await.unwrap();
    let forged_nc = SseAttr::new_ssekms_v3_from_envelope(
        false,
        false,
        nonce_prefix,
        32,
        env_nc.provider_kind,
        env_nc.wrap_alg,
        env_nc.key_version,
        env_nc.wrap_iv,
        env_nc.wrapped_dek,
        "k1".to_string(),
        "{}".to_string(),
    )
    .unwrap();
    let metrics_nc = KmsMetrics::default();
    let ok_nc = s3_server::kms::authorize_read_sse_async(
        Some(&forged_nc),
        None,
        None,
        Some(&helper_prov),
        &metrics_nc,
        &ctx_b,
        false,
    )
    .await
    .unwrap();
    assert!(ok_nc.is_some(), "negative control should unwrap when mock skips AAD check");
    assert_eq!(metrics_nc.auth_failures_total(), 0);
    helper.set_skip_aad_verify(false);

    // Negative control for KMIP AES-GCM: disable AAD verification on KMIP mock -> exact same
    // cross-key relocated unwrap succeeds (proving KMIP GCM AAD check caught the relocation!).
    let aad_kmip_a = sse_kms_wrap_aad_v3_digest(
        &ctx_a,
        0,
        &nonce_prefix,
        SSE_KMS_PROVIDER_KMIP_2_1,
        "",
        "k1",
        "{}",
    )
    .unwrap();
    kmip.state.lock().skip_aad_verify = true;
    let env_kmip_nc = kmip_gcm.wrap_dek("k1", &dek, &aad_kmip_a, "{}").await.unwrap();
    let kmip_nc_attr = SseAttr::new_ssekms_v3_from_envelope(
        false,
        false,
        nonce_prefix,
        32,
        env_kmip_nc.provider_kind,
        env_kmip_nc.wrap_alg,
        env_kmip_nc.key_version.clone(),
        env_kmip_nc.wrap_iv.clone(),
        env_kmip_nc.wrapped_dek.clone(),
        "k1".to_string(),
        "{}".to_string(),
    )
    .unwrap();
    let metrics_knc = KmsMetrics::default();
    let ok_knc = s3_server::kms::authorize_read_sse_async(
        Some(&kmip_nc_attr),
        None,
        None,
        Some(&kmip_gcm),
        &metrics_knc,
        &ctx_b,
        false,
    )
    .await
    .unwrap();
    assert!(ok_knc.is_some(), "KMIP GCM negative control should unwrap when mock skips AAD");
    assert_eq!(metrics_knc.auth_failures_total(), 0);
    kmip.state.lock().skip_aad_verify = false;

    // KMIP tampered empty key_version must fail closed with 403 KMS.InvalidCiphertextException
    // (never silently falling back to key_id as UniqueIdentifier).
    let kmip_empty_kv = SseAttr::new_ssekms_v3_from_envelope(
        false,
        false,
        nonce_prefix,
        32,
        env_kmip_nc.provider_kind,
        env_kmip_nc.wrap_alg,
        String::new(),
        env_kmip_nc.wrap_iv,
        env_kmip_nc.wrapped_dek,
        "k1".to_string(),
        "{}".to_string(),
    )
    .unwrap();
    let metrics_ekv = KmsMetrics::default();
    let ekv_err = s3_server::kms::authorize_read_sse_async(
        Some(&kmip_empty_kv),
        None,
        None,
        Some(&kmip_gcm),
        &metrics_ekv,
        &ctx_a,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(ekv_err.status, 403);
    assert_eq!(ekv_err.code, "KMS.InvalidCiphertextException");
    assert_eq!(metrics_ekv.auth_failures_total(), 1);

    // KMIP state disambiguation on revoked key: deactivating u1 causes OP_DECRYPT failure ->
    // GetAttributes(TAG_STATE) confirms Deactivated -> maps to KeyRevoked (403 KMS.DisabledException).
    kmip.state.lock().keys[0].state = STATE_DEACTIVATED;
    let metrics_rev = KmsMetrics::default();
    let rev_err = s3_server::kms::authorize_read_sse_async(
        Some(&kmip_nc_attr),
        None,
        None,
        Some(&kmip_gcm),
        &metrics_rev,
        &ctx_a,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(rev_err.status, 403);
    assert_eq!(rev_err.code, "KMS.DisabledException");
    kmip.state.lock().keys[0].state = STATE_ACTIVE;

    // ProviderMismatch: reading a helper-rpc object with KMIP provider returns 403 KMS.InvalidCiphertextException!
    let metrics_pm = KmsMetrics::default();
    let pm_err = s3_server::kms::authorize_read_sse_async(
        Some(&forged_nc),
        None,
        None,
        Some(&kmip_gcm),
        &metrics_pm,
        &ctx_b,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(pm_err.status, 403);
    assert_eq!(pm_err.code, "KMS.InvalidCiphertextException");
    assert_eq!(metrics_pm.auth_failures_total(), 1);

    // Verify stored wrap_alg discriminants match spec.
    assert_eq!(SSE_KMS_WRAP_ALG_KMIP_AES256_GCM, 1);
    assert_eq!(SSE_KMS_WRAP_ALG_KMIP_AES256_KWP_AAD64, 2);

    helper.stop.store(true, Ordering::Relaxed);
    kmip.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 6. DEK Lease Cache: ManualClock TTL, revocation epoch purge, stale-epoch race
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_dek_lease_cache_ttl_revocation_epoch_race_and_clear() {
    let dir = TempDir::new().unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    let helper = MockHelperDaemon::new(&[("cache-k1", "v1", [0x88; 32])]);
    helper.set_lease_ttl(10);
    let addr = helper.spawn_mtls(false, client_ca_pem).await;
    let raw_prov: Arc<dyn SseKmsProvider> = Arc::new(
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(&format!("mtls://{}", addr), Some("localhost"), false)
                .unwrap(),
            timeout: Duration::from_secs(5),
            max_concurrency: 8,
            tls_cert: Some(ReloadingCert::open(&client_cert_p, &client_key_p).unwrap()),
            tls_ca: Some(ReloadingServerCa::open(&server_ca_p).unwrap()),
        })
        .unwrap(),
    );

    let clock = Arc::new(ManualClock::new(1_000_000_000));
    let metrics = Arc::new(KmsMetrics::default());
    let cache = DekLeaseCache::new(
        DekLeaseCacheConfig {
            ttl: Duration::from_secs(60),
            max_entries: 64,
        },
        Arc::clone(&clock) as Arc<dyn s3_server::clock::Clock>,
        Arc::clone(&metrics),
    );
    let cached = CachedKmsProvider::new(Arc::clone(&raw_prov), Arc::clone(&cache));

    let dek = SseDek::from_raw([0x9A; 32]);
    let aad1 = [0x01; 32];
    let aad2 = [0x02; 32];
    let env1 = cached.wrap_dek("cache-k1", &dek, &aad1, "{}").await.unwrap();
    let env2 = cached.wrap_dek("cache-k1", &dek, &aad2, "{}").await.unwrap();

    // 1st unwrap -> miss, populates cache (capped by provider lease_ttl=10s).
    let (u1, _) = cached
        .unwrap_dek("cache-k1", &env1.key_version, env1.wrap_alg, &env1.wrap_iv, &env1.wrapped_dek, &aad1, "{}")
        .await
        .unwrap();
    assert_eq!(u1.raw_bytes(), dek.raw_bytes());
    assert_eq!(helper.unwrap_calls.load(Ordering::Relaxed), 1);
    assert_eq!(cache.len(), 1);

    // 2nd unwrap at +5s -> cache HIT (no outbound RPC!).
    clock.advance(5_000_000_000);
    let (u1b, _) = cached
        .unwrap_dek("cache-k1", &env1.key_version, env1.wrap_alg, &env1.wrap_iv, &env1.wrapped_dek, &aad1, "{}")
        .await
        .unwrap();
    assert_eq!(u1b.raw_bytes(), dek.raw_bytes());
    assert_eq!(helper.unwrap_calls.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.cache_hits.load(Ordering::Relaxed), 1);

    // Advance past provider's 10s lease ceiling (+6s -> +11s total) -> expired -> MISS!
    clock.advance(6_000_000_000);
    let _ = cached
        .unwrap_dek("cache-k1", &env1.key_version, env1.wrap_alg, &env1.wrap_iv, &env1.wrapped_dek, &aad1, "{}")
        .await
        .unwrap();
    assert_eq!(helper.unwrap_calls.load(Ordering::Relaxed), 2);
    assert_eq!(cache.len(), 1);

    // Revoke key on helper: unwrap of env2 fails with KeyRevoked AND immediately purges env1!
    helper.revoke_key("cache-k1");
    let rev_err = cached
        .unwrap_dek("cache-k1", &env2.key_version, env2.wrap_alg, &env2.wrap_iv, &env2.wrapped_dek, &aad2, "{}")
        .await
        .unwrap_err();
    assert!(matches!(rev_err, KmsProviderError::KeyRevoked { .. }));
    assert_eq!(cache.len(), 0, "KeyRevoked must purge all cached DEKs for key_id");

    // Stale-epoch race: captured_epoch from before revoke_key MUST NOT insert into cache.
    let stale_epoch = cache.capture_epoch("race-key");
    cache.revoke_key("race-key");
    let ck = compute_dek_cache_key(1, 0, "race-key", "v1", &[0; 12], &[0; 48], &aad1, "{}");
    cache.insert("race-key", ck, &dek, 60, stale_epoch);
    assert_eq!(cache.len(), 0, "stale-epoch insert after revoke_key must be rejected");

    // Current epoch inserts cleanly; clear() (SIGHUP) wipes it immediately.
    let fresh_epoch = cache.capture_epoch("race-key");
    cache.insert("race-key", ck, &dek, 60, fresh_epoch);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.clear(), 1);
    assert_eq!(cache.len(), 0);

    helper.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 7. Error mapping (503 SlowDown/ServiceUnavailable + Retry-After, 400, 403) &
//    lock-free async concurrency
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_error_mapping_concurrency_cap_and_lock_free_async() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    let helper = MockHelperDaemon::new(&[("k-ok", "v1", [0x44; 32]), ("k-deny", "v1", [0x45; 32])]);
    helper.set_access_denied("k-deny", true);
    let addr = helper.spawn_mtls(false, client_ca_pem).await;

    let prov: Arc<dyn SseKmsProvider> = Arc::new(
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(&format!("mtls://{}", addr), Some("localhost"), false)
                .unwrap(),
            timeout: Duration::from_millis(250),
            max_concurrency: 1,
            tls_cert: Some(ReloadingCert::open(&client_cert_p, &client_key_p).unwrap()),
            tls_ca: Some(ReloadingServerCa::open(&server_ca_p).unwrap()),
        })
        .unwrap(),
    );

    let (handle, base, _) = start_server_with_kms(&data_dir, Some(Arc::clone(&prov))).await;
    let c = reqwest::Client::new();
    assert_eq!(
        c.put(format!("{}/err-bkt", base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // KeyNotFound -> 400 KMS.NotFoundException
    let r_nf = c
        .put(format!("{}/err-bkt/nf", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "does-not-exist")
        .body("hi")
        .send()
        .await
        .unwrap();
    assert_eq!(r_nf.status(), StatusCode::BAD_REQUEST);
    assert!(r_nf.text().await.unwrap().contains("KMS.NotFoundException"));

    // AccessDenied -> 403 AccessDenied
    let r_ad = c
        .put(format!("{}/err-bkt/ad", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "k-deny")
        .body("hi")
        .send()
        .await
        .unwrap();
    assert_eq!(r_ad.status(), StatusCode::FORBIDDEN);
    assert!(r_ad.text().await.unwrap().contains("AccessDenied"));

    // Unavailable -> 503 KMS.ServiceUnavailableException + Retry-After: 5
    helper.set_unavailable(true);
    let r_unavail = c
        .put(format!("{}/err-bkt/unavail", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "k-ok")
        .body("hi")
        .send()
        .await
        .unwrap();
    assert_eq!(r_unavail.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r_unavail.headers()["retry-after"], "5");
    assert!(r_unavail
        .text()
        .await
        .unwrap()
        .contains("KMS.ServiceUnavailableException"));
    helper.set_unavailable(false);

    // Concurrency cap = 1 + lock-free async check:
    // Start a 150ms slow KMS PUT; immediately issue:
    //   (a) a 2nd KMS PUT -> 503 SlowDown + Retry-After: 1
    //   (b) a plaintext PUT on another key -> finishes fast (< 100ms, never blocked by KMS .await!)
    helper.set_delay(Duration::from_millis(180));
    let c1 = c.clone();
    let u_slow = format!("{}/err-bkt/slow-kms", base);
    let slow_task = tokio::spawn(async move {
        c1.put(&u_slow)
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, "k-ok")
            .body("slow")
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let t0 = Instant::now();
    let fast_plain = c
        .put(format!("{}/err-bkt/fast-plain", base))
        .body("fast")
        .send()
        .await
        .unwrap();
    let fast_elapsed = t0.elapsed();
    assert_eq!(fast_plain.status(), StatusCode::OK);
    assert!(
        fast_elapsed < Duration::from_millis(120),
        "plaintext PUT was blocked by in-flight KMS RPC: {:?}",
        fast_elapsed
    );

    let r_over = c
        .put(format!("{}/err-bkt/overloaded", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "k-ok")
        .body("over")
        .send()
        .await
        .unwrap();
    assert_eq!(r_over.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r_over.headers()["retry-after"], "1");
    assert!(r_over.text().await.unwrap().contains("SlowDown"));
    assert_eq!(slow_task.await.unwrap().status(), StatusCode::OK);

    // Timeout (delay 400ms > timeout 250ms) -> 503 KMS.ServiceUnavailableException + Retry-After: 5
    helper.set_delay(Duration::from_millis(400));
    let r_to = c
        .put(format!("{}/err-bkt/timed-out", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "k-ok")
        .body("timeout")
        .send()
        .await
        .unwrap();
    assert_eq!(r_to.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r_to.headers()["retry-after"], "5");
    assert!(r_to
        .text()
        .await
        .unwrap()
        .contains("KMS.ServiceUnavailableException"));

    let _ = handle.shutdown_gracefully(Duration::from_secs(5)).await;
    helper.stop.store(true, Ordering::Relaxed);
}

// =============================================================================
// 8. Real binary startup fail-closed health check
// =============================================================================

#[cfg(feature = "kms-external")]
#[test]
fn kms_binary_startup_health_check_fails_closed_when_unreachable() {
    let dir = TempDir::new().unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");

    // Grab and immediately drop a loopback TCP port so nothing listens on it.
    let closed_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let bin = env!("CARGO_BIN_EXE_awanfs");
    let out = Command::new(bin)
        .args([
            "--port",
            "0",
            "--allow-anonymous",
            "--sse-kms-provider",
            "kmip",
            "--sse-kms-endpoint",
            &format!("127.0.0.1:{}", closed_port),
            "--sse-kms-tls-ca",
            server_ca_p.to_str().unwrap(),
            "--sse-kms-tls-cert",
            client_cert_p.to_str().unwrap(),
            "--sse-kms-tls-key",
            client_key_p.to_str().unwrap(),
            "--sse-kms-timeout",
            "500ms",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "expected exit 2 on unreachable KMIP health check, got {:?}, stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("external KMS startup health check failed"),
        "unexpected stderr: {}",
        stderr
    );
}

// =============================================================================
// 9. Raw-HTTP SigV4 signed-vs-consumed parity for SSE-KMS headers (AGENTS.md)
// =============================================================================

#[cfg(feature = "kms-external")]
#[tokio::test]
async fn kms_raw_http_sigv4_scope_parity_refuses_unsigned_kms_headers() {
    use s3_server::{compute_sigv4_signature, sha256_hex, SigV4KeyCache};

    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let server_ca_p = copy_fixture_0600(dir.path(), "server_ca.pem");
    let client_cert_p = copy_fixture_0600(dir.path(), "writer.pem");
    let client_key_p = copy_fixture_0600(dir.path(), "writer.key");
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();

    let helper = MockHelperDaemon::new(&[("sig-k1", "v1", [0x5A; 32])]);
    let helper_addr = helper.spawn_mtls(false, client_ca_pem).await;
    let prov: Arc<dyn SseKmsProvider> = Arc::new(
        HelperRpcKmsProvider::new(HelperRpcConfig {
            endpoint: parse_helper_endpoint(
                &format!("mtls://{}", helper_addr),
                Some("localhost"),
                false,
            )
            .unwrap(),
            timeout: Duration::from_secs(5),
            max_concurrency: 8,
            tls_cert: Some(ReloadingCert::open(&client_cert_p, &client_key_p).unwrap()),
            tls_ca: Some(ReloadingServerCa::open(&server_ca_p).unwrap()),
        })
        .unwrap(),
    );

    let ak = "AKIAKMSSIGTEST000001";
    let sk = "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo";
    let mut state = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
    state.auth = AuthConfig {
        allow_anonymous: false,
        credentials: Some((ak.to_string(), sk.to_string())),
    };
    state.sse_kms_provider = Some(Arc::clone(&prov));
    let state = Arc::new(state);
    let handle = start_s3_reactor_with("127.0.0.1:0".parse().unwrap(), Arc::clone(&state), None)
        .await
        .unwrap();
    let addr = handle.local_addr;
    let host = addr.to_string();
    let cache = SigV4KeyCache::new();

    let now_utc = chrono_like_amz_date();
    let date_stamp = &now_utc[..8];

    let send_raw = |method: &str,
                    path: &str,
                    body: &[u8],
                    signed_extra: &[(&str, &str)],
                    unsigned_extra: &[(&str, &str)]| {
        let host = host.clone();
        let now_utc = now_utc.clone();
        let date_stamp = date_stamp.to_string();
        let body = body.to_vec();
        let signed_extra: Vec<(String, String)> = signed_extra
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), (*v).to_string()))
            .collect();
        let unsigned_extra: Vec<(String, String)> = unsigned_extra
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let method = method.to_string();
        let path = path.to_string();
        let cache = &cache;
        async move {
            let payload_hash = sha256_hex(&body);
            let mut hdrs: Vec<(String, String)> = vec![
                ("host".to_string(), host.clone()),
                ("x-amz-content-sha256".to_string(), payload_hash.clone()),
                ("x-amz-date".to_string(), now_utc.clone()),
            ];
            hdrs.extend(signed_extra.clone());
            hdrs.sort_by(|a, b| a.0.cmp(&b.0));
            let canonical_hdrs: String =
                hdrs.iter().map(|(k, v)| format!("{}:{}\n", k, v)).collect();
            let signed_names: String = hdrs
                .iter()
                .map(|(k, _)| k.as_str())
                .collect::<Vec<_>>()
                .join(";");
            let canonical_req = format!(
                "{}\n{}\n\n{}\n{}\n{}",
                method, path, canonical_hdrs, signed_names, payload_hash
            );
            let scope = format!("{}/us-east-1/s3/aws4_request", date_stamp);
            let sts = format!(
                "AWS4-HMAC-SHA256\n{}\n{}\n{}",
                now_utc,
                scope,
                sha256_hex(canonical_req.as_bytes())
            );
            let sig = compute_sigv4_signature(cache, sk, &date_stamp, "us-east-1", "s3", &sts);
            let auth = format!(
                "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
                ak, scope, signed_names, sig
            );
            let mut wire = format!(
                "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n",
                method,
                path,
                host,
                body.len(),
                auth,
                now_utc,
                payload_hash
            );
            for (k, v) in &signed_extra {
                wire.push_str(&format!("{}: {}\r\n", k, v));
            }
            for (k, v) in &unsigned_extra {
                wire.push_str(&format!("{}: {}\r\n", k, v));
            }
            wire.push_str("\r\n");

            let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            tcp.write_all(wire.as_bytes()).await.unwrap();
            tcp.write_all(&body).await.unwrap();
            tcp.flush().await.unwrap();
            let mut resp = Vec::new();
            tcp.read_to_end(&mut resp).await.unwrap();
            String::from_utf8_lossy(&resp).to_string()
        }
    };

    // Create bucket (signed).
    let mk = send_raw("PUT", "/sig-bkt", b"", &[], &[]).await;
    assert!(mk.starts_with("HTTP/1.1 200"), "CreateBucket failed: {}", mk);

    let ctx_b64 = base64_encode(br#"{"env":"prod"}"#);

    // 1. Unsigned x-amz-server-side-encryption-aws-kms-key-id -> MUST be refused 400 AuthorizationHeaderMalformed and ZERO wrap calls!
    let r_unsigned_kid = send_raw(
        "PUT",
        "/sig-bkt/obj1",
        b"secret",
        &[("x-amz-server-side-encryption", "aws:kms")],
        &[("x-amz-server-side-encryption-aws-kms-key-id", "sig-k1")],
    )
    .await;
    assert!(
        r_unsigned_kid.starts_with("HTTP/1.1 400")
            && r_unsigned_kid.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "unsigned kms-key-id must be refused 400 AuthorizationHeaderMalformed, got: {}",
        r_unsigned_kid
    );
    assert_eq!(helper.wrap_calls.load(Ordering::Relaxed), 0);

    // 2. Unsigned x-amz-server-side-encryption-context -> MUST be refused 400 AuthorizationHeaderMalformed and ZERO wrap calls!
    let r_unsigned_ctx = send_raw(
        "PUT",
        "/sig-bkt/obj2",
        b"secret",
        &[
            (HDR_SSE, "aws:kms"),
            (HDR_SSE_KMS_KEY_ID, "sig-k1"),
        ],
        &[(HDR_SSE_KMS_CONTEXT, &ctx_b64)],
    )
    .await;
    assert!(
        r_unsigned_ctx.starts_with("HTTP/1.1 400")
            && r_unsigned_ctx.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "unsigned kms-context must be refused 400 AuthorizationHeaderMalformed, got: {}",
        r_unsigned_ctx
    );
    assert_eq!(helper.wrap_calls.load(Ordering::Relaxed), 0);

    // 2b. Presigned PUT URL omitting x-amz-server-side-encryption-aws-kms-key-id from
    // X-Amz-SignedHeaders, with unsigned kms header injected on wire -> MUST be refused 400!
    {
        let scope = format!("{}/us-east-1/s3/aws4_request", date_stamp);
        let cred_enc = format!("{}%2F{}%2Fus-east-1%2Fs3%2Faws4_request", ak, date_stamp);
        let canon_qs = format!(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={}&X-Amz-Date={}&X-Amz-Expires=300&X-Amz-SignedHeaders=host",
            cred_enc, now_utc
        );
        let canon_req = format!(
            "PUT\n/sig-bkt/presigned-hijack\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
            canon_qs, host
        );
        let sts = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            now_utc,
            scope,
            sha256_hex(canon_req.as_bytes())
        );
        let sig = compute_sigv4_signature(&cache, sk, date_stamp, "us-east-1", "s3", &sts);
        let wire = format!(
            "PUT /sig-bkt/presigned-hijack?{}&X-Amz-Signature={} HTTP/1.1\r\nHost: {}\r\nContent-Length: 6\r\n{}: aws:kms\r\n{}: sig-k1\r\nConnection: close\r\n\r\nsecret",
            canon_qs, sig, host, HDR_SSE, HDR_SSE_KMS_KEY_ID
        );
        let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        tcp.write_all(wire.as_bytes()).await.unwrap();
        tcp.flush().await.unwrap();
        let mut resp = Vec::new();
        tcp.read_to_end(&mut resp).await.unwrap();
        let resp_s = String::from_utf8_lossy(&resp);
        assert!(
            resp_s.starts_with("HTTP/1.1 400")
                && resp_s.contains("<Code>AuthorizationQueryParametersError</Code>"),
            "presigned URL with unsigned SSE-KMS header must be refused 400 AuthorizationQueryParametersError, got: {}",
            resp_s
        );
        assert_eq!(helper.wrap_calls.load(Ordering::Relaxed), 0);
    }

    // 3. Properly signed SSE-KMS headers -> 200 OK and decrypts cleanly!
    let r_ok = send_raw(
        "PUT",
        "/sig-bkt/obj-ok",
        b"signed-kms-payload",
        &[
            (HDR_SSE, "aws:kms"),
            (HDR_SSE_KMS_KEY_ID, "sig-k1"),
            (HDR_SSE_KMS_CONTEXT, &ctx_b64),
        ],
        &[],
    )
    .await;
    assert!(r_ok.starts_with("HTTP/1.1 200"), "signed PUT failed: {}", r_ok);
    assert_eq!(helper.wrap_calls.load(Ordering::Relaxed), 1);

    let r_get = send_raw("GET", "/sig-bkt/obj-ok", b"", &[], &[]).await;
    assert!(r_get.starts_with("HTTP/1.1 200"), "signed GET failed: {}", r_get);
    assert!(r_get.ends_with("signed-kms-payload"));

    // 4. Revoking the KEK causes HTTP GET to fail closed with 403 KMS.DisabledException!
    helper.revoke_key("sig-k1");
    let r_revoked = send_raw("GET", "/sig-bkt/obj-ok", b"", &[], &[]).await;
    assert!(
        r_revoked.starts_with("HTTP/1.1 403")
            && r_revoked.contains("<Code>KMS.DisabledException</Code>"),
        "revoked KEK GET must return 403 KMS.DisabledException, got: {}",
        r_revoked
    );

    let _ = handle.shutdown_gracefully(Duration::from_secs(5)).await;
    helper.stop.store(true, Ordering::Relaxed);
}

#[cfg(feature = "kms-external")]
fn chrono_like_amz_date() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Convert Unix timestamp to YYYYMMDDTHHMMSSZ (civil-from-days algorithm, Hinnant).
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", y, m, d, hh, mm, ss)
}

// =============================================================================
// 10. Proptest fuzzing of pure-Rust KMIP 2.1 TTLV decoder (zero panics)
// =============================================================================

#[cfg(feature = "kms-external")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]
    #[test]
    fn kms_kmip_ttlv_decoder_never_panics_on_arbitrary_bytes(data in proptest::collection::vec(any::<u8>(), 0..512)) {
        let _ = decode_item(&data);
        if data.len() >= 8 {
            let hdr: [u8; 8] = data[..8].try_into().unwrap();
            let _ = parse_frame_header(&hdr);
        }
    }
}

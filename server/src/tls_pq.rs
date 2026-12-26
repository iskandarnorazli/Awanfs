#![forbid(unsafe_code)]
//! Hybrid post-quantum TLS 1.3 key exchange `X25519MLKEM768` (IANA `0x11EC`,
//! IETF `draft-ietf-tls-ecdhe-mlkem-03` §4 / NIST FIPS 203 ML-KEM-768 + RFC 7748 X25519),
//! layered over `ring` behind `--features pq-tls` (#900).
//!
//! Wire layout (`draft-ietf-tls-ecdhe-mlkem-03` §4):
//! - Client KeyShare (`1216` bytes): `mlkem768_encapsulation_key[1184] || x25519_pubkey[32]`
//! - Server KeyShare (`1120` bytes): `mlkem768_ciphertext[1088] || x25519_pubkey[32]`
//! - Shared Secret (`64` bytes): `mlkem768_shared_secret[32] || x25519_shared_secret[32]`

use crate::sse::ZeroizeBytes;
use core::fmt;
use ml_kem::array::Array;
use ml_kem::{
    B32, Ciphertext, Decapsulate, DecapsulationKey, EncapsulationKey, KeyExport, MlKem768, Seed,
};
use ring::agreement;
use ring::rand::{SecureRandom, SystemRandom};
use rustls::crypto::{
    ActiveKeyExchange, CompletedKeyExchange, CryptoProvider, SharedSecret, SupportedKxGroup,
};
use rustls::ffdhe_groups::FfdheGroup;
use rustls::{Error, NamedGroup, PeerMisbehaved, ProtocolVersion};

pub const MLKEM768_ENCAP_KEY_LEN: usize = 1184;
pub const MLKEM768_CIPHERTEXT_LEN: usize = 1088;
pub const MLKEM768_SHARED_SECRET_LEN: usize = 32;
pub const X25519_PUB_KEY_LEN: usize = 32;
pub const X25519_SHARED_SECRET_LEN: usize = 32;
pub const CLIENT_KEY_SHARE_LEN: usize = MLKEM768_ENCAP_KEY_LEN + X25519_PUB_KEY_LEN;
pub const SERVER_KEY_SHARE_LEN: usize = MLKEM768_CIPHERTEXT_LEN + X25519_PUB_KEY_LEN;
pub const HYBRID_SHARED_SECRET_LEN: usize = MLKEM768_SHARED_SECRET_LEN + X25519_SHARED_SECRET_LEN;

const INVALID_KEY_SHARE: Error = Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare);

/// Splits a `1216`-byte client `X25519MLKEM768` KeyShare into
/// `(mlkem768_encapsulation_key[1184], x25519_pubkey[32])`.
pub(crate) fn split_client_share(share: &[u8]) -> Option<(&[u8], &[u8])> {
    if share.len() != CLIENT_KEY_SHARE_LEN {
        return None;
    }
    Some(share.split_at(MLKEM768_ENCAP_KEY_LEN))
}

/// Splits a `1120`-byte server `X25519MLKEM768` KeyShare into
/// `(mlkem768_ciphertext[1088], x25519_pubkey[32])`.
pub(crate) fn split_server_share(share: &[u8]) -> Option<(&[u8], &[u8])> {
    if share.len() != SERVER_KEY_SHARE_LEN {
        return None;
    }
    Some(share.split_at(MLKEM768_CIPHERTEXT_LEN))
}

/// Concatenates `mlkem_part || x25519_part` in `draft-ietf-tls-ecdhe-mlkem-03` §4 byte order
/// (ML-KEM-768 first, X25519 second).
pub(crate) fn concat_hybrid(mlkem_part: &[u8], x25519_part: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(mlkem_part.len() + x25519_part.len());
    out.extend_from_slice(mlkem_part);
    out.extend_from_slice(x25519_part);
    out
}

fn fill_random(rng: &SystemRandom, dst: &mut [u8]) -> Result<(), Error> {
    rng.fill(dst)
        .map_err(|_| Error::FailedToGetRandomBytes)
}

#[derive(Debug)]
struct X25519MlKem768Group;

/// `SupportedKxGroup` implementing `NamedGroup::X25519MLKEM768` (`0x11EC`) over
/// pure-Rust FIPS 203 `ml-kem` + `ring` X25519.
pub static X25519MLKEM768: &dyn SupportedKxGroup = &X25519MlKem768Group;

struct ActiveX25519MlKem768 {
    dk: DecapsulationKey<MlKem768>,
    x25519_priv: agreement::EphemeralPrivateKey,
    x25519_pub: agreement::PublicKey,
    combined_pub_key: Vec<u8>,
}

impl fmt::Debug for ActiveX25519MlKem768 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveX25519MlKem768")
            .field("group", &NamedGroup::X25519MLKEM768)
            .field("pub_key_len", &self.combined_pub_key.len())
            .finish()
    }
}

impl SupportedKxGroup for X25519MlKem768Group {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let rng = SystemRandom::new();

        // Generate 64-byte FIPS 203 (d || z) seed and zeroize temporary buffers immediately.
        let mut seed_buf = ZeroizeBytes(vec![0u8; 64]);
        fill_random(&rng, &mut seed_buf.0)?;
        let mut seed_arr = Seed::try_from(seed_buf.0.as_slice()).map_err(|_| Error::FailedToGetRandomBytes)?;
        let dk = DecapsulationKey::<MlKem768>::from_seed(seed_arr);
        crate::sse::zeroize(seed_arr.as_mut_slice());
        drop(seed_buf);

        let x25519_priv = agreement::EphemeralPrivateKey::generate(&agreement::X25519, &rng)
            .map_err(|_| Error::FailedToGetRandomBytes)?;
        let x25519_pub = x25519_priv
            .compute_public_key()
            .map_err(|_| Error::FailedToGetRandomBytes)?;

        let ek_bytes = dk.encapsulation_key().to_bytes();
        let combined_pub_key = concat_hybrid(ek_bytes.as_slice(), x25519_pub.as_ref());
        debug_assert_eq!(combined_pub_key.len(), CLIENT_KEY_SHARE_LEN);

        Ok(Box::new(ActiveX25519MlKem768 {
            dk,
            x25519_priv,
            x25519_pub,
            combined_pub_key,
        }))
    }

    fn start_and_complete(&self, peer_pub_key: &[u8]) -> Result<CompletedKeyExchange, Error> {
        let (ek_bytes, x25519_peer_bytes) = split_client_share(peer_pub_key).ok_or(INVALID_KEY_SHARE)?;

        // Decode and validate ML-KEM-768 encapsulation key (FIPS 203 §7.2 modulus < 3329 check).
        let ek_arr = Array::try_from(ek_bytes).map_err(|_| INVALID_KEY_SHARE)?;
        let ek = EncapsulationKey::<MlKem768>::new(&ek_arr).map_err(|_| INVALID_KEY_SHARE)?;

        let rng = SystemRandom::new();
        let x25519_priv = agreement::EphemeralPrivateKey::generate(&agreement::X25519, &rng)
            .map_err(|_| Error::FailedToGetRandomBytes)?;
        let x25519_pub = x25519_priv
            .compute_public_key()
            .map_err(|_| Error::FailedToGetRandomBytes)?;

        // ring::agreement::agree_ephemeral rejects all-zero X25519 shared secrets (RFC 7748 §6.1).
        let x25519_peer = agreement::UnparsedPublicKey::new(&agreement::X25519, x25519_peer_bytes);
        let x25519_ss = agreement::agree_ephemeral(x25519_priv, &x25519_peer, |ss| ZeroizeBytes(ss.to_vec()))
            .map_err(|_| INVALID_KEY_SHARE)?;
        if x25519_ss.0.len() != X25519_SHARED_SECRET_LEN {
            return Err(INVALID_KEY_SHARE);
        }

        // Generate 32-byte FIPS 203 encapsulation randomness m and zeroize temporary buffers.
        let mut m_buf = ZeroizeBytes(vec![0u8; 32]);
        fill_random(&rng, &mut m_buf.0)?;
        let mut m_arr = B32::try_from(m_buf.0.as_slice()).map_err(|_| Error::FailedToGetRandomBytes)?;
        let (ct, mut mlkem_ss) = ek.encapsulate_deterministic(&m_arr);
        crate::sse::zeroize(m_arr.as_mut_slice());
        drop(m_buf);

        let combined_secret = ZeroizeBytes(concat_hybrid(mlkem_ss.as_slice(), &x25519_ss.0));
        crate::sse::zeroize(mlkem_ss.as_mut_slice());
        debug_assert_eq!(combined_secret.0.len(), HYBRID_SHARED_SECRET_LEN);
        let secret = SharedSecret::from(combined_secret.0.as_slice());
        // Drop ZeroizeBytes with full 64-byte length intact so Drop wipes all secret bytes.
        drop(combined_secret);
        drop(x25519_ss);

        let server_share = concat_hybrid(ct.as_slice(), x25519_pub.as_ref());
        debug_assert_eq!(server_share.len(), SERVER_KEY_SHARE_LEN);

        Ok(CompletedKeyExchange {
            group: NamedGroup::X25519MLKEM768,
            pub_key: server_share,
            secret,
        })
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn name(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }

    fn fips(&self) -> bool {
        false
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        version == ProtocolVersion::TLSv1_3
    }
}

impl ActiveKeyExchange for ActiveX25519MlKem768 {
    fn complete(self: Box<Self>, peer_pub_key: &[u8]) -> Result<SharedSecret, Error> {
        let (ct_bytes, x25519_peer_bytes) = split_server_share(peer_pub_key).ok_or(INVALID_KEY_SHARE)?;

        let x25519_peer = agreement::UnparsedPublicKey::new(&agreement::X25519, x25519_peer_bytes);
        let x25519_ss = agreement::agree_ephemeral(self.x25519_priv, &x25519_peer, |ss| ZeroizeBytes(ss.to_vec()))
            .map_err(|_| INVALID_KEY_SHARE)?;
        if x25519_ss.0.len() != X25519_SHARED_SECRET_LEN {
            return Err(INVALID_KEY_SHARE);
        }

        let ct = Ciphertext::<MlKem768>::try_from(ct_bytes).map_err(|_| INVALID_KEY_SHARE)?;
        let mut mlkem_ss = self.dk.decapsulate(&ct);

        let combined_secret = ZeroizeBytes(concat_hybrid(mlkem_ss.as_slice(), &x25519_ss.0));
        crate::sse::zeroize(mlkem_ss.as_mut_slice());
        debug_assert_eq!(combined_secret.0.len(), HYBRID_SHARED_SECRET_LEN);
        Ok(SharedSecret::from(combined_secret.0.as_slice()))
    }

    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        Some((NamedGroup::X25519, self.x25519_pub.as_ref()))
    }

    fn complete_hybrid_component(self: Box<Self>, peer_pub_key: &[u8]) -> Result<SharedSecret, Error> {
        if peer_pub_key.len() != X25519_PUB_KEY_LEN {
            return Err(INVALID_KEY_SHARE);
        }
        let x25519_peer = agreement::UnparsedPublicKey::new(&agreement::X25519, peer_pub_key);
        let x25519_ss = agreement::agree_ephemeral(self.x25519_priv, &x25519_peer, |ss| ZeroizeBytes(ss.to_vec()))
            .map_err(|_| INVALID_KEY_SHARE)?;
        Ok(SharedSecret::from(x25519_ss.0.as_slice()))
    }

    fn pub_key(&self) -> &[u8] {
        &self.combined_pub_key
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn group(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }
}

/// Builds a `ring`-backed `CryptoProvider` that prefers `X25519MLKEM768` first while keeping
/// classical `X25519`, `secp256r1`, and `secp384r1` fallback groups (`--pq-tls`).
pub fn ring_with_x25519mlkem768() -> CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    let mut groups: Vec<&'static dyn SupportedKxGroup> = Vec::with_capacity(provider.kx_groups.len() + 1);
    groups.push(X25519MLKEM768);
    groups.extend(provider.kx_groups);
    provider.kx_groups = groups;
    provider
}

/// Builds a `ring`-backed `CryptoProvider` offering ONLY `X25519MLKEM768` (`--require-pq-tls`).
pub fn ring_only_x25519mlkem768() -> CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.kx_groups = vec![X25519MLKEM768];
    provider
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn decode_hex(s: &str) -> Vec<u8> {
        let bytes = s.as_bytes();
        assert_eq!(bytes.len() % 2, 0);
        let mut out = Vec::with_capacity(bytes.len() / 2);
        for pair in bytes.as_chunks::<2>().0 {
            let hi = (pair[0] as char).to_digit(16).expect("valid hex") as u8;
            let lo = (pair[1] as char).to_digit(16).expect("valid hex") as u8;
            out.push((hi << 4) | lo);
        }
        out
    }

    fn sha256_hex(data: &[u8]) -> String {
        let digest = Sha256::digest(data);
        let mut out = String::with_capacity(64);
        for b in digest {
            out.push_str(&format!("{:02x}", b));
        }
        out
    }

    /// Pinned NIST FIPS 203 ACVP ML-KEM-768 keyGen + encapDecap vectors
    /// (`usnistgov/ACVP-Server` commit `65370b86`), RFC 9935 LAMPS ML-KEM-768 vector,
    /// and `draft-ietf-tls-ecdhe-mlkem-03` §4 raw byte-order hex KATs.
    #[test]
    fn nist_fips203_and_ietf_byte_order_kats() {
        // 1. NamedGroup wire code point & version/FIPS properties.
        assert_eq!(u16::from(X25519MLKEM768.name()), 0x11EC);
        assert_eq!(X25519MLKEM768.name(), NamedGroup::X25519MLKEM768);
        assert!(!X25519MLKEM768.fips());
        assert!(X25519MLKEM768.ffdhe_group().is_none());
        assert!(X25519MLKEM768.usable_for_version(ProtocolVersion::TLSv1_3));
        assert!(!X25519MLKEM768.usable_for_version(ProtocolVersion::TLSv1_2));

        // 2. NIST ACVP ML-KEM-keyGen-FIPS203 tcId=26 (ML-KEM-768).
        let acvp_d = decode_hex("e34a701c4c87582f42264ee422d3c684d97611f2523efe0c998af05056d693dc");
        let acvp_z = decode_hex("a85768f3486bd32a01bf9a8f21ea938e648eae4e5448c34c3eb88820b159eedd");
        let mut acvp_seed_bytes = [0u8; 64];
        acvp_seed_bytes[..32].copy_from_slice(&acvp_d);
        acvp_seed_bytes[32..].copy_from_slice(&acvp_z);
        let acvp_dk = DecapsulationKey::<MlKem768>::from_seed(Seed::from(acvp_seed_bytes));
        let acvp_ek = acvp_dk.encapsulation_key().to_bytes();
        assert_eq!(acvp_ek.len(), MLKEM768_ENCAP_KEY_LEN);
        assert_eq!(
            sha256_hex(acvp_ek.as_slice()),
            "7799c9d8eef172aa78c073514f2f039c240de8c5cb61bca82ba0bc46041ce279"
        );
        assert_eq!(
            &acvp_ek.as_slice()[..32],
            decode_hex("6d14a071f7cc452558d5e71a7b087062ecb1386844588246126402b1fa163773").as_slice()
        );
        assert_eq!(
            &acvp_ek.as_slice()[MLKEM768_ENCAP_KEY_LEN - 32..],
            decode_hex("26a9ef50c2bc80ba146226216fe62968a60d04e8c170d741c7a2b0e1abdac968").as_slice()
        );

        // 3. RFC 9935 / IETF LAMPS ML-KEM-768 seed 00..3f -> exact ek SHA-256.
        let lamps_seed: [u8; 64] = core::array::from_fn(|i| i as u8);
        let lamps_dk = DecapsulationKey::<MlKem768>::from_seed(Seed::from(lamps_seed));
        let lamps_ek = lamps_dk.encapsulation_key().to_bytes();
        assert_eq!(
            sha256_hex(lamps_ek.as_slice()),
            "0b7934c83125c788995e2ba6bd761e33046b3e40571be53e023309a29f398cc9"
        );

        // 4. NIST ACVP ML-KEM-encapDecap-FIPS203 tcId=26 (ML-KEM-768 encapsulation).
        let encap_ek_bytes = decode_hex(concat!(
            "89d2cb65f94dcbfc890efc7d0e5a7a38344d1641a3d0b024d50797a5f23c3a18",
            "b3101a1269069f43a842bacc098a8821271c673db1beb33034e4d7774d16635c",
            "7c2c3c2763453538bc1632e1851591a51642974e5928abb8e55fe55612f9b141",
            "aff015545394b2092e590970ec29a7b7e7aa1fb4493bf7cb731906c2a5cb49e6",
            "614859064e19b8fa26af51c44b5e7535bfdac072b646d3ea490d277f0d97ced4",
            "7395fed91e8f2bce0e3ca122c2025f74067ab928a822b35653a74f06757629af",
            "b1a1caf237100ea935e793c8f58a71b3d6ae2c8658b10150d4a38f572a0d49d2",
            "8ae89451d338326fdb3b4350036c1081117740edb86b12081c5c1223dbb5660d",
            "5b3cb3787d481849304c68be875466f14ee5495c2bd795ae412d09002d65b871",
            "9b90cba3603ac4958ea03cc138c86f7851593125334701b677f82f4952a4c93b",
            "5b4c134bb42a857fd15c650864a6aa94eb691c0b691be4684c1f5b7490467fc0",
            "1b1d1fda4dda35c4ecc231bc73a6fef42c99d34eb82a4d014987b3e386910c62",
            "679a118f3c5bd9f467e4162042424357db92ef484a4a1798c1257e870a30cb20",
            "aaa0335d83314fe0aa7e63a862648041a72a6321523220b1ace9bb701b21ac12",
            "53cb812c15575a9085eabeade73a4ae76e6a7b158a20586d78a5ac620a5c9abc",
            "c9c043350a73656b0abe822da5e0ba76045fad75401d7a3b703791b7e9926171",
            "0f86b72421d240a347638377205a152c794130a4e047742b888303bddc309116",
            "764de7424cebea6db65348ac537e01a9cc56ea667d5aa87ac9aaa4317d262c10",
            "143050b8d07a728ca633c13e468abcead372c77b8ecf3b986b98c1e55860b2b4",
            "216766ad874c35ed7205068739230220b5a2317d102c598356f168acbe80608d",
            "e4c9a710b8dd07078cd7c671058af1b0b8304a314f7b29be78a933c7b9294424",
            "954a1bf8bc745de86198659e0e1225a910726074969c39a97c19240601a46e01",
            "3dcdcb677a8cbd2c95a40629c256f24a328951df57502ab30772cc7e5b850027",
            "c8551781ce4985bdacf6b865c104e8a4bc65c41694d456b7169e45ab3d7acabe",
            "afe23ad6a7b94d1979a2f4c1cae7cd77d681d290b5d8e451bfdcccf5310b9d12",
            "a88ec29b10255d5e17a192670aa9731c5ca67ec784c502781be8527d6fc003c6",
            "701b3632284b40307a527c7620377feb0b73f722c9e3cd4dec64876b93ab5b7c",
            "fc4a657f852b659282864384f442b22e8a21109387b8b47585fc680d0ba45c7a",
            "8b1d7274bda57845d100d0f42a3b74628773351fd7ac305b2497639be90b3f4f",
            "71a6aa3561eecc6a691bb5cb3914d8634ca1e1af543c049a8c6e868c51f0423b",
            "d2d5ae09b79e57c27f3fe3ae2b26a441babfc6718ce8c05b4fe793b910b8fbcb",
            "be7f1013242b40e0514d0bdc5c88bac594c794ce5122fbf34896819147b92838",
            "1587963b0b90034aa07a10be176e01c80ad6a4b71b10af4241400a2a4cbbc059",
            "61a15ec1474ed51a3cc6d35800679a462809caa3ab4f7094cd6610b4a700cba9",
            "39e7eac93e38c99755908727619ed76a34e53c4fa25bfc97008206697dd145e5",
            "b9188e5b014e941681e15fe3e132b8a3903474148ba28b987111c9bcb3989bbb",
            "c671c581b44a492845f288e62196e471fed3c39c1bbddb0837d0d4706b0922c4",
        ));
        assert_eq!(encap_ek_bytes.len(), MLKEM768_ENCAP_KEY_LEN);
        assert_eq!(
            sha256_hex(&encap_ek_bytes),
            "2d50c6c9908667afe27abe147d0f5277af75512a39024edc1bf893369ac69bca"
        );
        let encap_ek = EncapsulationKey::<MlKem768>::new(
            &Array::try_from(encap_ek_bytes.as_slice()).expect("1184B ek"),
        )
        .expect("valid NIST ACVP ML-KEM-768 ek");
        let acvp_m = B32::try_from(
            decode_hex("2ce74ad291133518fe60c7df5d251b9d82add48462ff505c6e547e949e6b6bf7").as_slice(),
        )
        .expect("32B m");
        let (ct, k) = encap_ek.encapsulate_deterministic(&acvp_m);
        assert_eq!(ct.len(), MLKEM768_CIPHERTEXT_LEN);
        assert_eq!(
            sha256_hex(ct.as_slice()),
            "ac57163b80ead205b8323e1402b8ca66bece40d8df9994b12d43bbb4f6e19bf4"
        );
        assert_eq!(
            &ct.as_slice()[..32],
            decode_hex("56b42d593aab8e8773bd92d76eabddf3b1546f8326f57a7b773764b6c0dd3047").as_slice()
        );
        assert_eq!(
            k.as_slice(),
            decode_hex("2696d28e9c61c2a01ce9b1608dcb9d292785a0cd58efb7fe13b1de95f0db55b3").as_slice()
        );

        // 5. draft-ietf-tls-ecdhe-mlkem-03 §4 raw byte-order hex KAT:
        //    Client share (1216B) = ML-KEM-768 ek[1184] || X25519 Alice pub[32] (RFC 7748 §6.1)
        //    Server share (1120B) = ML-KEM-768 ct[1088] || X25519 Bob pub[32] (RFC 7748 §6.1)
        //    Shared secret (64B)  = ML-KEM-768 ss[32]   || X25519 ss[32] (RFC 7748 §6.1)
        let x25519_alice_pub = decode_hex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a");
        let x25519_bob_pub = decode_hex("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
        let x25519_shared = decode_hex("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742");

        let client_share = concat_hybrid(&encap_ek_bytes, &x25519_alice_pub);
        assert_eq!(client_share.len(), CLIENT_KEY_SHARE_LEN);
        let (split_ek, split_x25519_c) = split_client_share(&client_share).expect("1216B split");
        assert_eq!(split_ek, encap_ek_bytes.as_slice());
        assert_eq!(split_x25519_c, x25519_alice_pub.as_slice());

        let server_share = concat_hybrid(ct.as_slice(), &x25519_bob_pub);
        assert_eq!(server_share.len(), SERVER_KEY_SHARE_LEN);
        let (split_ct, split_x25519_s) = split_server_share(&server_share).expect("1120B split");
        assert_eq!(split_ct, ct.as_slice());
        assert_eq!(split_x25519_s, x25519_bob_pub.as_slice());

        let hybrid_secret = concat_hybrid(k.as_slice(), &x25519_shared);
        assert_eq!(hybrid_secret.len(), HYBRID_SHARED_SECRET_LEN);
        assert_eq!(
            hybrid_secret,
            decode_hex(concat!(
                "2696d28e9c61c2a01ce9b1608dcb9d292785a0cd58efb7fe13b1de95f0db55b3",
                "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742",
            ))
        );

        // 6. Full round-trip over X25519MLKEM768 SupportedKxGroup + byte-order verification.
        let client_kx = X25519MLKEM768.start().expect("client start");
        assert_eq!(client_kx.pub_key().len(), CLIENT_KEY_SHARE_LEN);
        let completed = X25519MLKEM768
            .start_and_complete(client_kx.pub_key())
            .expect("server start_and_complete");
        assert_eq!(completed.group, NamedGroup::X25519MLKEM768);
        assert_eq!(completed.pub_key.len(), SERVER_KEY_SHARE_LEN);
        assert_eq!(completed.secret.secret_bytes().len(), HYBRID_SHARED_SECRET_LEN);
        let client_ss = client_kx.complete(&completed.pub_key).expect("client complete");
        assert_eq!(client_ss.secret_bytes(), completed.secret.secret_bytes());
    }

    #[test]
    fn malformed_keyshares_rejected_symmetrically() {
        // Server rejects wrong client KeyShare lengths (!= 1216B).
        for bad_len in [0usize, 32, 1184, 1215, 1217, 2048] {
            let bad = vec![0x42u8; bad_len];
            let err = X25519MLKEM768
                .start_and_complete(&bad)
                .err()
                .expect("wrong client share length must fail");
            assert_eq!(err, INVALID_KEY_SHARE, "bad_len={bad_len}");
        }

        // Server rejects ML-KEM-768 encapsulation key with coefficient >= 3329 (FIPS 203 §7.2).
        let valid_client = X25519MLKEM768.start().expect("start");
        let mut bad_mod = valid_client.pub_key().to_vec();
        bad_mod[0] = 0xFF;
        bad_mod[1] = 0xFF;
        let err = X25519MLKEM768
            .start_and_complete(&bad_mod)
            .err()
            .expect("coeff >= 3329 must fail");
        assert_eq!(err, INVALID_KEY_SHARE);

        // Server rejects all-zero X25519 peer public key (low-order point).
        let mut zero_x25519 = valid_client.pub_key().to_vec();
        zero_x25519[MLKEM768_ENCAP_KEY_LEN..].fill(0);
        let err = X25519MLKEM768
            .start_and_complete(&zero_x25519)
            .err()
            .expect("all-zero X25519 share must fail");
        assert_eq!(err, INVALID_KEY_SHARE);

        // Client rejects wrong server KeyShare lengths (!= 1120B).
        for bad_len in [0usize, 32, 1088, 1119, 1121, 1216] {
            let kx = X25519MLKEM768.start().expect("start");
            let bad = vec![0x24u8; bad_len];
            let err = kx
                .complete(&bad)
                .err()
                .expect("wrong server share length must fail");
            assert_eq!(err, INVALID_KEY_SHARE, "bad_len={bad_len}");
        }

        // Client rejects all-zero X25519 server share.
        let kx = X25519MLKEM768.start().expect("start");
        let mut zero_server_x25519 = vec![0x11u8; SERVER_KEY_SHARE_LEN];
        zero_server_x25519[MLKEM768_CIPHERTEXT_LEN..].fill(0);
        let err = kx
            .complete(&zero_server_x25519)
            .err()
            .expect("all-zero X25519 server share must fail");
        assert_eq!(err, INVALID_KEY_SHARE);
    }
}

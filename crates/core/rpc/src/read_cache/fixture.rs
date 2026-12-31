// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! In-memory test identities. The test CA and leaves are discarded on exit.
use super::auth::{Credentials, Identity, Peer};
use openssl::{
    asn1::{Asn1Integer, Asn1Time},
    bn::BigNum,
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::{PKey, Private},
    x509::{
        extension::{BasicConstraints, KeyUsage, SubjectAlternativeName},
        X509NameBuilder, X509,
    },
};
use tokio::time::Instant;
use tokio_rustls::rustls::{pki_types::PrivatePkcs8KeyDer, RootCertStore};

fn issue(serial: u32, parent: Option<&(X509, PKey<Private>)>) -> (X509, PKey<Private>) {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
    let key = PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", &format!("drc-test-{serial}"))
        .unwrap();
    let name = name.build();
    let mut b = X509::builder().unwrap();
    b.set_version(2).unwrap();
    b.set_serial_number(&Asn1Integer::from_bn(&BigNum::from_u32(serial).unwrap()).unwrap())
        .unwrap();
    b.set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    b.set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    b.set_pubkey(&key).unwrap();
    b.set_subject_name(&name).unwrap();
    if let Some((ca, signer)) = parent {
        b.set_issuer_name(ca.subject_name()).unwrap();
        let san = SubjectAlternativeName::new()
            .dns("worker.invalid")
            .build(&b.x509v3_context(Some(ca), None))
            .unwrap();
        b.append_extension(san).unwrap();
        b.append_extension(BasicConstraints::new().critical().build().unwrap())
            .unwrap();
        b.sign(signer, MessageDigest::sha256()).unwrap();
    } else {
        b.set_issuer_name(&name).unwrap();
        b.append_extension(BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        b.append_extension(KeyUsage::new().key_cert_sign().crl_sign().build().unwrap())
            .unwrap();
        b.sign(&key, MessageDigest::sha256()).unwrap();
    }
    (b.build(), key)
}

pub fn directory(peers: Vec<Peer>, expires: Instant) -> Vec<Credentials> {
    let ca = issue(1, None);
    let mut roots = RootCertStore::empty();
    roots.add(ca.0.to_der().unwrap().into()).unwrap();
    let entries: Vec<_> = peers
        .into_iter()
        .enumerate()
        .map(|(i, peer)| {
            let (cert, key) = issue(2 + i as u32, Some(&ca));
            (
                Identity {
                    peer,
                    leaf: cert.to_der().unwrap().into(),
                    expires,
                },
                PrivatePkcs8KeyDer::from(key.private_key_to_pkcs8().unwrap()),
            )
        })
        .collect();
    let public: Vec<_> = entries.iter().map(|(id, _)| id.clone()).collect();
    entries
        .into_iter()
        .map(|(own_identity, key)| Credentials {
            own_identity,
            key: key.into(),
            roots: roots.clone(),
            peers: public.clone(),
        })
        .collect()
}

use async_trait::async_trait;
use flink_crypto::signal::{
    CiphertextMessageType, Direction, GenericSignedPreKey as _, IdentityChange, IdentityKey,
    IdentityKeyPair, IdentityKeyStore, KyberPreKeyId, KyberPreKeyRecord, KyberPreKeyStore,
    PreKeyId, PreKeyRecord, PreKeyStore, ProtocolAddress, PublicKey, SenderKeyRecord,
    SenderKeyStore, SessionRecord, SessionStore, SignalProtocolError, SignedPreKeyId,
    SignedPreKeyRecord, SignedPreKeyStore,
};
use flink_store::{Store, Table};

/// libsignal's storage traits on top of Flink's encrypted [`Store`]. The traits are
/// implemented for `&SignalStore`, so libsignal can hold several of them at once.
pub struct SignalStore<S: Store> {
    pub(crate) store: S,
    identity: IdentityKeyPair,
    registration_id: u32,
}

fn io_err(what: &'static str) -> SignalProtocolError {
    SignalProtocolError::InvalidState(what, "local store".to_owned())
}

fn address_key(a: &ProtocolAddress) -> Vec<u8> {
    format!("{}.{}", a.name(), u32::from(a.device_id())).into_bytes()
}

impl<S: Store> SignalStore<S> {
    pub fn create(store: S, identity: IdentityKeyPair, registration_id: u32) -> Self {
        Self {
            store,
            identity,
            registration_id,
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }
}

impl<S: Store> flink_crypto::signal::ProtocolStore for &SignalStore<S> {}

#[async_trait(?Send)]
impl<S: Store> IdentityKeyStore for &SignalStore<S> {
    async fn get_identity_key_pair(&self) -> Result<IdentityKeyPair, SignalProtocolError> {
        Ok(self.identity)
    }

    async fn get_local_registration_id(&self) -> Result<u32, SignalProtocolError> {
        Ok(self.registration_id)
    }

    async fn save_identity(
        &mut self,
        address: &ProtocolAddress,
        identity: &IdentityKey,
    ) -> Result<IdentityChange, SignalProtocolError> {
        let key = address_key(address);
        let old = self
            .store
            .get(Table::SignalIdentities, &key)
            .await
            .map_err(|_| io_err("identity get"))?;
        self.store
            .put(Table::SignalIdentities, &key, &identity.serialize())
            .await
            .map_err(|_| io_err("identity put"))?;
        Ok(match old {
            Some(o) if o.as_slice() != &*identity.serialize() => IdentityChange::ReplacedExisting,
            _ => IdentityChange::NewOrUnchanged,
        })
    }

    async fn is_trusted_identity(
        &self,
        address: &ProtocolAddress,
        identity: &IdentityKey,
        _direction: Direction,
    ) -> Result<bool, SignalProtocolError> {
        // The device identity key is pinned by the account-signed device certificate, which
        // Flink checks before a session is used. Here: trust on first use, then pinned.
        let known = self
            .store
            .get(Table::SignalIdentities, &address_key(address))
            .await
            .map_err(|_| io_err("identity get"))?;
        Ok(known.is_none_or(|k| k.as_slice() == &*identity.serialize()))
    }

    async fn get_identity(
        &self,
        address: &ProtocolAddress,
    ) -> Result<Option<IdentityKey>, SignalProtocolError> {
        let known = self
            .store
            .get(Table::SignalIdentities, &address_key(address))
            .await
            .map_err(|_| io_err("identity get"))?;
        known.map(|k| IdentityKey::decode(&k)).transpose()
    }
}

#[async_trait(?Send)]
impl<S: Store> SessionStore for &SignalStore<S> {
    async fn load_session(
        &self,
        address: &ProtocolAddress,
    ) -> Result<Option<SessionRecord>, SignalProtocolError> {
        let raw = self
            .store
            .get(Table::SignalSessions, &address_key(address))
            .await
            .map_err(|_| io_err("session get"))?;
        raw.map(|r| SessionRecord::deserialize(&r)).transpose()
    }

    async fn store_session(
        &mut self,
        address: &ProtocolAddress,
        record: &SessionRecord,
    ) -> Result<(), SignalProtocolError> {
        let bytes = record.serialize()?;
        self.store
            .put(Table::SignalSessions, &address_key(address), &bytes)
            .await
            .map_err(|_| io_err("session put"))
    }
}

#[async_trait(?Send)]
impl<S: Store> PreKeyStore for &SignalStore<S> {
    async fn get_pre_key(&self, id: PreKeyId) -> Result<PreKeyRecord, SignalProtocolError> {
        let raw = self
            .store
            .get(Table::SignalPreKeys, &u32::from(id).to_be_bytes())
            .await
            .map_err(|_| io_err("prekey get"))?;
        PreKeyRecord::deserialize(&raw.ok_or(SignalProtocolError::InvalidPreKeyId)?)
    }

    async fn save_pre_key(
        &mut self,
        id: PreKeyId,
        record: &PreKeyRecord,
    ) -> Result<(), SignalProtocolError> {
        let bytes = record.serialize()?;
        self.store
            .put(Table::SignalPreKeys, &u32::from(id).to_be_bytes(), &bytes)
            .await
            .map_err(|_| io_err("prekey put"))
    }

    async fn remove_pre_key(&mut self, id: PreKeyId) -> Result<(), SignalProtocolError> {
        self.store
            .delete(Table::SignalPreKeys, &u32::from(id).to_be_bytes())
            .await
            .map_err(|_| io_err("prekey delete"))
            .map(|_| ())
    }
}

#[async_trait(?Send)]
impl<S: Store> SignedPreKeyStore for &SignalStore<S> {
    async fn get_signed_pre_key(
        &self,
        id: SignedPreKeyId,
    ) -> Result<SignedPreKeyRecord, SignalProtocolError> {
        let raw = self
            .store
            .get(Table::SignalSignedPreKeys, &u32::from(id).to_be_bytes())
            .await
            .map_err(|_| io_err("signed prekey get"))?;
        SignedPreKeyRecord::deserialize(&raw.ok_or(SignalProtocolError::InvalidSignedPreKeyId)?)
    }

    async fn save_signed_pre_key(
        &mut self,
        id: SignedPreKeyId,
        record: &SignedPreKeyRecord,
    ) -> Result<(), SignalProtocolError> {
        let bytes = record.serialize()?;
        self.store
            .put(
                Table::SignalSignedPreKeys,
                &u32::from(id).to_be_bytes(),
                &bytes,
            )
            .await
            .map_err(|_| io_err("signed prekey put"))
    }
}

#[async_trait(?Send)]
impl<S: Store> KyberPreKeyStore for &SignalStore<S> {
    async fn get_kyber_pre_key(
        &self,
        id: KyberPreKeyId,
    ) -> Result<KyberPreKeyRecord, SignalProtocolError> {
        let raw = self
            .store
            .get(Table::SignalKyberPreKeys, &u32::from(id).to_be_bytes())
            .await
            .map_err(|_| io_err("kyber get"))?;
        KyberPreKeyRecord::deserialize(&raw.ok_or(SignalProtocolError::InvalidKyberPreKeyId)?)
    }

    async fn save_kyber_pre_key(
        &mut self,
        id: KyberPreKeyId,
        record: &KyberPreKeyRecord,
    ) -> Result<(), SignalProtocolError> {
        let bytes = record.serialize()?;
        self.store
            .put(
                Table::SignalKyberPreKeys,
                &u32::from(id).to_be_bytes(),
                &bytes,
            )
            .await
            .map_err(|_| io_err("kyber put"))
    }

    /// Last-resort Kyber prekeys may be used several times, but never twice with the same
    /// base key: that would be a replayed PreKey message.
    async fn mark_kyber_pre_key_used(
        &mut self,
        id: KyberPreKeyId,
        signed: SignedPreKeyId,
        base_key: &PublicKey,
    ) -> Result<(), SignalProtocolError> {
        let mut key = b"kyber-base:".to_vec();
        key.extend_from_slice(&u32::from(id).to_be_bytes());
        key.extend_from_slice(&u32::from(signed).to_be_bytes());
        key.extend_from_slice(&base_key.serialize());
        if self
            .store
            .get(Table::SignalKyberPreKeys, &key)
            .await
            .map_err(|_| io_err("kyber used get"))?
            .is_some()
        {
            return Err(SignalProtocolError::InvalidMessage(
                CiphertextMessageType::PreKey,
                "reused base key".to_owned(),
            ));
        }
        self.store
            .put(Table::SignalKyberPreKeys, &key, &[1])
            .await
            .map_err(|_| io_err("kyber used put"))
    }
}

#[async_trait(?Send)]
impl<S: Store> SenderKeyStore for &SignalStore<S> {
    async fn store_sender_key(
        &mut self,
        sender: &ProtocolAddress,
        distribution_id: uuid::Uuid,
        record: &SenderKeyRecord,
    ) -> Result<(), SignalProtocolError> {
        let mut key = address_key(sender);
        key.extend_from_slice(distribution_id.as_bytes());
        let bytes = record.serialize()?;
        self.store
            .put(Table::SignalSenderKeys, &key, &bytes)
            .await
            .map_err(|_| io_err("sender key put"))
    }

    async fn load_sender_key(
        &mut self,
        sender: &ProtocolAddress,
        distribution_id: uuid::Uuid,
    ) -> Result<Option<SenderKeyRecord>, SignalProtocolError> {
        let mut key = address_key(sender);
        key.extend_from_slice(distribution_id.as_bytes());
        let raw = self
            .store
            .get(Table::SignalSenderKeys, &key)
            .await
            .map_err(|_| io_err("sender key get"))?;
        raw.map(|r| SenderKeyRecord::deserialize(&r)).transpose()
    }
}

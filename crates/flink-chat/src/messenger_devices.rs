use std::time::{Duration, SystemTime};

use flink_crypto::signal::process_prekey_bundle;
use flink_crypto::{
    DeviceIdentity, DeviceLinkInitiator, DeviceLinkSecrets, HybridVerifyingKey, SecretBytes,
    account_id, create_rng, ct_eq, device_certificate_ref, random_array, sign_device_certificate,
    sign_object, verify_object, verify_prekey_bundle,
};
use flink_mailbox::MailboxOwner;
use flink_store::{Store, Table};
use flink_types::limits::MAX_ACCOUNT_DEVICES;
use flink_types::{
    PROTOCOL_VERSION, TypeTag, decode_canonical, decode_limited, encode_canonical, pb,
};

use crate::messenger::{MessengerParts, derive_token, device_address};
use crate::messenger_contacts::device_record;
use crate::{ChatError, ChatEvent, Messenger, OutgoingEnvelope};

const K_OWN_DEVICES: &[u8] = b"own-devices";
const PEER_PREFIX: &[u8] = b"peer:";

/// Whether a stored device record is the device of this certificate (id and identity key).
pub(crate) fn same_device(record: &pb::DeviceRecord, cert: &pb::DeviceCertificate) -> bool {
    record
        .certificate
        .as_ref()
        .and_then(|o| decode_canonical::<pb::DeviceCertificate>(&o.body).ok())
        .is_some_and(|k| {
            k.device_id == cert.device_id
                && ct_eq(&k.device_identity_key, &cert.device_identity_key)
        })
}

pub(crate) fn record_device_id(record: &pb::DeviceRecord) -> Option<Vec<u8>> {
    record
        .certificate
        .as_ref()
        .and_then(|o| decode_canonical::<pb::DeviceCertificate>(&o.body).ok())
        .map(|c| c.device_id)
}

/// A device that is being linked to an existing account (the new device's side). It never
/// receives the account seed.
pub struct LinkingDevice {
    device: DeviceIdentity,
    initiator: DeviceLinkInitiator,
    mailbox: MailboxOwner,
    contact_mailbox: MailboxOwner,
    token_seed: SecretBytes<32>,
    peer_id: String,
}

impl LinkingDevice {
    pub fn create(peer_id: &str) -> Result<Self, ChatError> {
        Ok(Self {
            device: DeviceIdentity::create()?,
            initiator: DeviceLinkInitiator::create(),
            mailbox: MailboxOwner::create()?,
            contact_mailbox: MailboxOwner::create()?,
            token_seed: SecretBytes::new(random_array()?),
            peer_id: peer_id.to_owned(),
        })
    }

    /// Shown as a QR code to the existing device.
    pub fn offer(&self) -> &pb::DeviceLinkOffer {
        self.initiator.offer()
    }

    /// The existing device's answer: both now show the match code.
    pub fn finish(&self, answer: &pb::DeviceLinkAnswer) -> Result<DeviceLinkSecrets, ChatError> {
        Ok(self.initiator.finish(answer)?)
    }

    /// After the person confirmed the match code on both devices: our public keys and mailbox,
    /// sealed with the link key.
    pub fn request(&self, secrets: &DeviceLinkSecrets, now: u64) -> Result<Vec<u8>, ChatError> {
        let req = pb::DeviceLinkRequest {
            certificate: Some(self.device.public_certificate(&self.peer_id, now)),
            mailbox_secret: self.mailbox.secret().expose_secret().to_vec(),
            token_seed: self.token_seed.expose_secret().to_vec(),
        };
        Ok(secrets.seal(&encode_canonical(&req))?)
    }

    /// Opens the bundle from the existing device and creates this device's messenger.
    pub async fn complete<S: Store>(
        self,
        store: S,
        secrets: &DeviceLinkSecrets,
        sealed_bundle: &[u8],
        now: u64,
    ) -> Result<Messenger<S>, ChatError> {
        let bundle: pb::DeviceLinkBundle =
            decode_limited(&secrets.open(sealed_bundle)?).map_err(|_| ChatError::Malformed)?;
        let account_proto = bundle.account_key.as_ref().ok_or(ChatError::Malformed)?;
        let account =
            HybridVerifyingKey::try_from_proto(account_proto).map_err(|_| ChatError::Crypto)?;
        let cert_obj = bundle.certificate.clone().ok_or(ChatError::Malformed)?;
        let body = verify_object(
            &account,
            TypeTag::DeviceCertificate,
            &cert_obj,
            &flink_types::VersionPolicy::new(PROTOCOL_VERSION),
            now,
        )?;
        let cert: pb::DeviceCertificate =
            decode_canonical(body).map_err(|_| ChatError::Malformed)?;
        let ours = self
            .device
            .public_certificate(&self.peer_id, cert.issued_at);
        if cert.device_id != ours.device_id
            || !ct_eq(&cert.device_identity_key, &ours.device_identity_key)
            || cert.device_key != ours.device_key
        {
            return Err(ChatError::Crypto);
        }
        let parts = MessengerParts {
            store,
            seed: None,
            account_public: account,
            device: self.device,
            certificate: cert_obj,
            mailbox: self.mailbox,
            contact_mailbox: self.contact_mailbox,
            token_seed: self.token_seed,
            display_name: crate::sanitize_display_name(&bundle.display_name),
        };
        let mut me = Box::pin(Messenger::from_parts(parts, now)).await?;
        let own_id = me.account_id();
        me.issue_token(&own_id).await?;
        for c in &bundle.contacts {
            let id = account_id(c.account_key.as_ref().ok_or(ChatError::Malformed)?);
            if c.state == pb::ContactState::Accepted as i32 {
                me.issue_token(&id).await?;
            }
            me.save_contact(c).await?;
        }
        me.save_own_devices(&bundle.own_devices.unwrap_or_default())
            .await?;
        Ok(me)
    }
}

impl<S: Store> Messenger<S> {
    pub(crate) fn sign_device_list(
        &self,
        version: u64,
        devices: Vec<pb::SignedObject>,
        revoked: Vec<Vec<u8>>,
    ) -> Result<pb::SignedObject, ChatError> {
        let list = pb::DeviceList {
            version,
            devices,
            revoked_device_ids: revoked,
        };
        Ok(sign_object(
            self.account_signer()?,
            TypeTag::DeviceList,
            PROTOCOL_VERSION,
            encode_canonical(&list),
            0,
            version,
        )?)
    }

    pub(crate) async fn load_own_devices(&self) -> Result<pb::OwnDevices, ChatError> {
        match self
            .signal
            .store()
            .get(Table::Settings, K_OWN_DEVICES)
            .await?
        {
            Some(raw) => decode_limited(&raw).map_err(|_| ChatError::Store),
            None => Ok(pb::OwnDevices::default()),
        }
    }

    pub(crate) async fn save_own_devices(&self, o: &pb::OwnDevices) -> Result<(), ChatError> {
        Ok(self
            .signal
            .store()
            .put(Table::Settings, K_OWN_DEVICES, &encode_canonical(o))
            .await?)
    }

    /// Our other devices (not revoked).
    pub async fn own_devices(&self) -> Result<Vec<pb::DeviceRecord>, ChatError> {
        Ok(self
            .load_own_devices()
            .await?
            .devices
            .into_iter()
            .filter(|d| !d.revoked)
            .collect())
    }

    /// A copy of sent content for our other devices.
    pub(crate) async fn copy_to_own_devices(
        &mut self,
        to: &[u8; 32],
        content: &pb::ChatContent,
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        let transcript = Self::content(
            pb::chat_content::Body::Sent(pb::SentTranscript {
                to_account: to.to_vec(),
                content: encode_canonical(content),
            }),
            now,
        )?;
        let mut out = Vec::new();
        for d in self.own_devices().await? {
            if d.mailbox_secret.len() == 32 && self.has_session(&d).await? {
                out.push(self.deliver_to_device(&d, &transcript, false, now).await?);
            }
        }
        Ok(out)
    }

    /// Devices we must fetch prekeys for (from the DHT at `prekey_record_key(account, device)`)
    /// before we can send to them: new devices of contacts, our own other devices, and devices
    /// of group members.
    pub async fn devices_needing_session(&self) -> Result<Vec<([u8; 32], Vec<u8>)>, ChatError> {
        let mut out = Vec::new();
        for c in self.contacts().await? {
            if c.state != pb::ContactState::Accepted as i32
                && c.state != pb::ContactState::Requested as i32
            {
                continue;
            }
            let id = account_id(c.account_key.as_ref().ok_or(ChatError::Store)?);
            for d in c.devices.iter().filter(|d| !d.revoked) {
                if !self.has_session(d).await? {
                    out.push((id, record_device_id(d).ok_or(ChatError::Store)?));
                }
            }
        }
        let own = self.account_id();
        for d in self.own_devices().await? {
            if !self.has_session(&d).await? {
                out.push((own, record_device_id(&d).ok_or(ChatError::Store)?));
            }
        }
        out.extend(self.group_devices_needing_session().await?);
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Prekeys fetched from the DHT for a device in [`Self::devices_needing_session`]: verified
    /// against the account key we already trust for that device, then a session is created.
    pub async fn add_device_session(
        &mut self,
        published: &pb::PublishedPrekeys,
        now: u64,
    ) -> Result<(), ChatError> {
        let cert_obj = published.device.as_ref().ok_or(ChatError::Malformed)?;
        // The account key inside is only used after we check it is one we already trust.
        let claimed: pb::DeviceCertificate =
            decode_canonical(&cert_obj.body).map_err(|_| ChatError::Malformed)?;
        let account_proto = claimed.account_key.as_ref().ok_or(ChatError::Malformed)?;
        let id = account_id(account_proto);
        let record = if id == self.account_id() {
            self.own_devices()
                .await?
                .into_iter()
                .find(|d| same_device(d, &claimed))
                .ok_or(ChatError::NotAllowed)?
        } else if let Some(c) = self.load_contact(&id).await? {
            c.devices
                .into_iter()
                .find(|d| !d.revoked && same_device(d, &claimed))
                .ok_or(ChatError::NotAllowed)?
        } else {
            // A group member's device: allowed only if a current group lists this certificate.
            if !self
                .group_lists_certificate(&id, &device_certificate_ref(cert_obj))
                .await?
            {
                return Err(ChatError::NotAllowed);
            }
            let record = device_record(cert_obj, &claimed)?;
            let peer = pb::PeerDeviceRecord {
                account_key: Some(account_proto.clone()),
                device: Some(record.clone()),
            };
            let key = [PEER_PREFIX, &device_certificate_ref(cert_obj)].concat();
            self.signal
                .store()
                .put(Table::Groups, &key, &encode_canonical(&peer))
                .await?;
            record
        };
        let account =
            HybridVerifyingKey::try_from_proto(account_proto).map_err(|_| ChatError::Crypto)?;
        let info = verify_prekey_bundle(published, &account, &self.policy, now)?;
        let address = device_address(&record)?;
        let own = self.own_address();
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(now);
        process_prekey_bundle(
            &address,
            &own,
            &mut &self.signal,
            &mut &self.signal,
            &info.bundle,
            at,
            &mut create_rng(),
        )
        .await
        .map_err(|_| ChatError::Crypto)?;
        Ok(())
    }

    /// A group member's device we fetched, by certificate reference.
    pub(crate) async fn peer_device(
        &self,
        cert_ref: &[u8; 32],
    ) -> Result<Option<pb::PeerDeviceRecord>, ChatError> {
        let key = [PEER_PREFIX, cert_ref].concat();
        let raw = self.signal.store().get(Table::Groups, &key).await?;
        raw.map(|r| decode_limited(&r).map_err(|_| ChatError::Store))
            .transpose()
    }

    /// The existing device answers a new device's offer; both show the match code.
    pub fn answer_link(
        offer: &pb::DeviceLinkOffer,
    ) -> Result<(pb::DeviceLinkAnswer, DeviceLinkSecrets), ChatError> {
        Ok(flink_crypto::answer_device_link(offer)?)
    }

    /// After the person confirmed the match code on both devices: signs the new device's
    /// certificate with the account key, returns the sealed bundle for the new device and the
    /// device-list updates for contacts and our other devices.
    pub async fn accept_link(
        &mut self,
        secrets: &DeviceLinkSecrets,
        sealed_request: &[u8],
        now: u64,
    ) -> Result<(Vec<u8>, Vec<OutgoingEnvelope>), ChatError> {
        let req: pb::DeviceLinkRequest =
            decode_limited(&secrets.open(sealed_request)?).map_err(|_| ChatError::Malformed)?;
        let cert = req.certificate.clone().ok_or(ChatError::Malformed)?;
        let cert_obj = sign_device_certificate(self.account_signer()?, cert)?;
        let signed: pb::DeviceCertificate =
            decode_canonical(&cert_obj.body).map_err(|_| ChatError::Malformed)?;
        let token_seed =
            SecretBytes::try_from_slice(&req.token_seed).ok_or(ChatError::Malformed)?;
        let own_id = self.account_id();
        let mut own = self.load_own_devices().await?;
        let mut list: pb::DeviceList = own
            .list
            .as_ref()
            .and_then(|l| decode_canonical(&l.body).ok())
            .unwrap_or_default();
        if list.devices.len() >= MAX_ACCOUNT_DEVICES {
            return Err(ChatError::NotAllowed);
        }
        list.devices.push(cert_obj.clone());
        let version = own.version.saturating_add(1);
        let list_obj = self.sign_device_list(version, list.devices, list.revoked_device_ids)?;
        let mut new_record = device_record(&cert_obj, &signed)?;
        new_record.mailbox_secret = req.mailbox_secret.clone();
        new_record.send_token = derive_token(&token_seed, &own_id)?.to_vec();
        // The new device's view of us: this device with its mailbox and a token for our account.
        let mine: pb::DeviceCertificate =
            decode_canonical(&self.certificate.body).map_err(|_| ChatError::Store)?;
        let mut me = device_record(&self.certificate, &mine)?;
        me.mailbox_secret = self.mailbox.secret().expose_secret().to_vec();
        me.send_token = self.issue_token(&own_id).await?.to_vec();
        let siblings: Vec<pb::DeviceRecord> =
            own.devices.iter().filter(|d| !d.revoked).cloned().collect();
        let mut bundle_devices = vec![me];
        bundle_devices.extend(siblings.iter().cloned());
        own.devices.push(new_record);
        own.list = Some(list_obj.clone());
        own.version = version;
        self.save_own_devices(&own).await?;
        let bundle = pb::DeviceLinkBundle {
            account_key: Some(self.account_key().clone()),
            certificate: Some(cert_obj),
            display_name: self.display_name.clone(),
            contacts: self.contacts().await?,
            own_devices: Some(pb::OwnDevices {
                devices: bundle_devices,
                list: Some(list_obj.clone()),
                version,
            }),
        };
        let sealed_bundle = secrets.seal(&encode_canonical(&bundle))?;
        let delivery_for = |peer: &[u8; 32]| -> Result<pb::DeviceDelivery, ChatError> {
            Ok(pb::DeviceDelivery {
                device_id: signed.device_id.clone(),
                mailbox_secret: req.mailbox_secret.clone(),
                send_token: derive_token(&token_seed, peer)?.to_vec(),
            })
        };
        let mut out = Vec::new();
        for c in self.contacts().await? {
            if c.state != pb::ContactState::Accepted as i32 {
                continue;
            }
            let id = account_id(c.account_key.as_ref().ok_or(ChatError::Store)?);
            let update = Self::content(
                pb::chat_content::Body::DeviceList(pb::DeviceListUpdate {
                    list: Some(list_obj.clone()),
                    delivery: vec![delivery_for(&id)?],
                }),
                now,
            )?;
            out.extend(
                self.send_content(&id, &update, now)
                    .await
                    .unwrap_or_default(),
            );
        }
        let update = Self::content(
            pb::chat_content::Body::DeviceList(pb::DeviceListUpdate {
                list: Some(list_obj),
                delivery: vec![delivery_for(&own_id)?],
            }),
            now,
        )?;
        for d in siblings {
            if d.mailbox_secret.len() == 32 && self.has_session(&d).await? {
                out.push(self.deliver_to_device(&d, &update, false, now).await?);
            }
        }
        Ok((sealed_bundle, out))
    }

    /// Revokes one of our other devices: a new device list without it, sent to every contact
    /// and our remaining devices. Its messages are refused from then on.
    pub async fn revoke_device(
        &mut self,
        device_id: &[u8; 16],
        now: u64,
    ) -> Result<Vec<OutgoingEnvelope>, ChatError> {
        if *device_id == self.device.device_id() {
            return Err(ChatError::NotAllowed);
        }
        let mut own = self.load_own_devices().await?;
        let mut list: pb::DeviceList = own
            .list
            .as_ref()
            .and_then(|l| decode_canonical(&l.body).ok())
            .unwrap_or_default();
        let before = list.devices.len();
        list.devices.retain(|o| {
            decode_canonical::<pb::DeviceCertificate>(&o.body)
                .map_or(true, |c| c.device_id != device_id)
        });
        if list.devices.len() == before {
            return Err(ChatError::UnknownContact);
        }
        list.revoked_device_ids.push(device_id.to_vec());
        let version = own.version.saturating_add(1);
        let list_obj = self.sign_device_list(version, list.devices, list.revoked_device_ids)?;
        for d in &mut own.devices {
            if record_device_id(d).as_deref() == Some(device_id.as_slice()) {
                d.revoked = true;
            }
        }
        own.list = Some(list_obj.clone());
        own.version = version;
        self.save_own_devices(&own).await?;
        let update = Self::content(
            pb::chat_content::Body::DeviceList(pb::DeviceListUpdate {
                list: Some(list_obj),
                delivery: Vec::new(),
            }),
            now,
        )?;
        let mut out = Vec::new();
        for c in self.contacts().await? {
            if c.state == pb::ContactState::Accepted as i32 {
                let id = account_id(c.account_key.as_ref().ok_or(ChatError::Store)?);
                out.extend(
                    self.send_content(&id, &update, now)
                        .await
                        .unwrap_or_default(),
                );
            }
        }
        for d in self.own_devices().await? {
            if d.mailbox_secret.len() == 32 && self.has_session(&d).await? {
                out.push(self.deliver_to_device(&d, &update, false, now).await?);
            }
        }
        Ok(out)
    }

    /// A device list from a contact or from our own account.
    pub(crate) async fn on_device_list_update(
        &mut self,
        sender: &[u8; 32],
        update: pb::DeviceListUpdate,
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let own = *sender == self.account_id();
        let (account_proto, stored_version) = if own {
            (
                self.account_key().clone(),
                self.load_own_devices().await?.version,
            )
        } else {
            let c = self
                .load_contact(sender)
                .await?
                .ok_or(ChatError::UnknownContact)?;
            (
                c.account_key.clone().ok_or(ChatError::Store)?,
                c.device_list_version,
            )
        };
        let account =
            HybridVerifyingKey::try_from_proto(&account_proto).map_err(|_| ChatError::Crypto)?;
        let list_obj = update.list.clone().ok_or(ChatError::Malformed)?;
        let body = verify_object(&account, TypeTag::DeviceList, &list_obj, &self.policy, now)?;
        let list: pb::DeviceList = decode_canonical(body).map_err(|_| ChatError::Malformed)?;
        if list.version <= stored_version || list_obj.epoch != list.version {
            return Ok(Vec::new());
        }
        let mut certs = Vec::new();
        for o in &list.devices {
            let b = verify_object(&account, TypeTag::DeviceCertificate, o, &self.policy, now)?;
            let cert: pb::DeviceCertificate =
                decode_canonical(b).map_err(|_| ChatError::Malformed)?;
            if cert.account_key.as_ref() != Some(&account_proto) {
                return Err(ChatError::Crypto);
            }
            certs.push((o.clone(), cert));
        }
        let old = if own {
            self.load_own_devices().await?.devices
        } else {
            self.load_contact(sender)
                .await?
                .map(|c| c.devices)
                .unwrap_or_default()
        };
        let mut devices = Vec::new();
        for (obj, cert) in &certs {
            if own && cert.device_id == self.device.device_id() {
                continue;
            }
            let mut record = match old.iter().find(|d| same_device(d, cert)) {
                Some(d) => d.clone(),
                None => device_record(obj, cert)?,
            };
            if let Some(del) = update
                .delivery
                .iter()
                .find(|d| d.device_id == cert.device_id)
            {
                record.mailbox_secret.clone_from(&del.mailbox_secret);
                record.send_token.clone_from(&del.send_token);
            }
            record.revoked = list.revoked_device_ids.contains(&cert.device_id);
            devices.push(record);
        }
        // Devices no longer listed stay known, marked revoked, so their messages are refused.
        for d in old {
            if !certs.iter().any(|(_, c)| same_device(&d, c)) {
                let mut d = d;
                d.revoked = true;
                devices.push(d);
            }
        }
        let mut events = vec![ChatEvent::DevicesChanged {
            account_id: *sender,
        }];
        if own {
            let still_listed = certs
                .iter()
                .any(|(_, c)| c.device_id == self.device.device_id());
            self.save_own_devices(&pb::OwnDevices {
                devices,
                list: Some(list_obj),
                version: list.version,
            })
            .await?;
            if !still_listed {
                events.push(ChatEvent::ThisDeviceRevoked);
            }
        } else {
            let mut c = self
                .load_contact(sender)
                .await?
                .ok_or(ChatError::UnknownContact)?;
            c.devices = devices;
            c.device_list_version = list.version;
            self.save_contact(&c).await?;
        }
        Ok(events)
    }
}

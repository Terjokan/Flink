//! Key holders replace their keys (D-074). Everyone makes a new key, which the old one signs;
//! the renewals travel as a `.flink-keys` file in normal chats. Then five of the old keys sign
//! the complete new set, and with that the old ones are worthless on every device.
use std::path::Path;

use data_encoding::HEXLOWER;
use serde_json::{Value, json};

use flink_core::publish_release;
use flink_crypto::sha256;
use flink_store::{Store, Table};
use flink_types::{decode_limited, encode_canonical, pb};
use flink_ui_bridge::{UiError, req_id, req_str};
use flink_update::{
    MasterObject, SIGNATURES_REQUIRED, UpdateState, create_master_key, merge_renewals,
    open_master_key, planned_rotation, renew_key, sign_master_object, valid_signers,
};

use crate::desktop_release::{
    KEY, KEY_PUBLIC, back_up_key, draft_bytes, key_index, public_text, read, send_file, state,
    update_err, write,
};
use crate::desktop_session::Session;
use crate::desktop_update::{check, save_state};

const NEXT_KEY: &[u8] = b"desktop:master_key_next";
const NEXT_KEY_PUBLIC: &[u8] = b"desktop:master_key_next_public";
const DRAFT: &[u8] = b"desktop:key_change_draft";
/// After this time the settings suggest new keys.
const KEYS_OLD_SECS: u64 = 365 * 86_400;

async fn draft(s: &Session) -> pb::KeyChangeDraft {
    match read(s.client.messenger().store(), DRAFT).await {
        Some(bytes) => decode_limited(&bytes).unwrap_or_default(),
        None => pb::KeyChangeDraft::default(),
    }
}

async fn save(s: &Session, mut draft: pb::KeyChangeDraft) -> Result<(), UiError> {
    draft.newest_manifest = state(s)?.newest_signed().to_vec();
    let store = s.client.messenger().store();
    write(store, DRAFT, &encode_canonical(&draft)).await
}

async fn delete(s: &Session, keys: &[&[u8]]) -> Result<(), UiError> {
    let store = s.client.messenger().store();
    for key in keys {
        store
            .delete(Table::Settings, key)
            .await
            .map_err(|_| UiError::Failed)?;
    }
    Ok(())
}

/// The key change computed here from the renewals, with the signatures that fit it.
fn signed(state: &UpdateState, draft: &pb::KeyChangeDraft) -> Result<pb::MasterSigned, UiError> {
    let rotation = planned_rotation(state, &draft.renewals).map_err(update_err)?;
    let mut all = pb::MasterSigned {
        kind: pb::MasterObjectKind::Rotation as i32,
        body: encode_canonical(&rotation),
        signatures: Vec::new(),
    };
    let mut kept: Vec<pb::MasterSignature> = Vec::new();
    for sig in &draft.signatures {
        all.signatures = vec![sig.clone()];
        if kept.iter().all(|k| k.key_index != sig.key_index)
            && !valid_signers(state.master_set(), &all).is_empty()
        {
            kept.push(sig.clone());
        }
    }
    kept.sort_by_key(|k| k.key_index);
    all.signatures = kept;
    Ok(all)
}

/// A short form of a public key that two people can compare on the phone.
fn fingerprint(key: &pb::HybridPublicKey) -> String {
    let hash = sha256(&[key.ed25519.as_slice(), &key.ml_dsa_65].concat());
    let text = HEXLOWER.encode(hash.get(..10).unwrap_or_default());
    let groups: Vec<&str> = (0..5)
        .filter_map(|i: usize| text.get(i.saturating_mul(4)..i.saturating_mul(4).saturating_add(4)))
        .collect();
    groups.join(" ")
}

pub async fn view(s: &Session, own: Option<u32>) -> Value {
    let Some(state) = s.update.state.as_ref() else {
        return Value::Null;
    };
    let d = draft(s).await;
    let signers: Vec<u32> = signed(state, &d)
        .map(|m| m.signatures.iter().map(|x| x.key_index).collect())
        .unwrap_or_default();
    let since = state.keys_since();
    json!({
        "set": state.master_set().set_id,
        "since": since,
        "old": since.is_some_and(|t| flink_core::now_unix().saturating_sub(t) > KEYS_OLD_SECS),
        "renewals": d.renewals.iter().map(|r| json!({
            "number": r.key_index.saturating_add(1),
            "fingerprint": r.next_key.as_ref().map(fingerprint),
            "confirmed": r.by_old.is_some(),
            "mine": Some(r.key_index) == own,
        })).collect::<Vec<_>>(),
        "signers": signers.iter().map(|i| i.saturating_add(1)).collect::<Vec<_>>(),
        "needed": SIGNATURES_REQUIRED,
        "signedByMe": own.is_some_and(|i| signers.contains(&i)),
    })
}

/// `Some`: an answer of its own; `None`: the caller answers with the whole status.
pub async fn command(
    s: &mut Session,
    downloads: &Path,
    cmd: &str,
    req: &Value,
    now: u64,
) -> Result<Option<Value>, UiError> {
    match cmd {
        "release_keys_renew" => return renew(s, downloads, req, now).await.map(Some),
        "release_keys_import" => import(s, req, now).await?,
        "release_keys_sign" => sign(s, req_str(req, "passphrase")?).await?,
        "release_keys_send" => {
            let d = draft(s).await;
            if d.renewals.is_empty() {
                return Err(UiError::NotFound);
            }
            let name = format!("Flink-{}.flink-keys", state(s)?.master_set().set_id);
            let to = req_id(req, "id")?;
            send_file(s, &to, &name, encode_canonical(&d), now).await?;
        }
        "release_keys_publish" => publish(s).await?,
        // The own new key goes too: it has not been used for anything yet.
        "release_keys_discard" => delete(s, &[DRAFT, NEXT_KEY, NEXT_KEY_PUBLIC]).await?,
        _ => return Err(UiError::NotAllowed),
    }
    Ok(None)
}

/// Makes the new key of this holder. `current`: passphrase of the key it replaces; without a
/// key on this device, `number` says whose place it takes.
async fn renew(s: &mut Session, downloads: &Path, req: &Value, now: u64) -> Result<Value, UiError> {
    // The key change names the update that stays valid: it should be the newest one.
    if s.network.is_online() {
        check(s).await;
    }
    let state = state(s)?;
    let store = s.client.messenger().store();
    let own = read(store, KEY_PUBLIC)
        .await
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|p| key_index(s, &p));
    let (index, old) = if let Some(i) = own {
        let file = read(store, KEY).await.ok_or(UiError::NotFound)?;
        let old = open_master_key(&file, req_str(req, "current")?).map_err(update_err)?;
        (i, Some(old))
    } else {
        let number = req.get("number").and_then(Value::as_u64);
        let index = number
            .and_then(|n| u32::try_from(n).ok()?.checked_sub(1))
            .ok_or(UiError::NotAllowed)?;
        (index, None)
    };
    let (key, file) = create_master_key(req_str(req, "passphrase")?).map_err(update_err)?;
    let renewal =
        renew_key(state.master_set(), index, old.as_ref(), &key, now).map_err(update_err)?;
    // Making another one replaces the first; the signatures were for the other set.
    let mut d = draft(s).await;
    d.renewals.retain(|r| r.key_index != index);
    d.renewals = merge_renewals(state.master_set(), &d.renewals, &[renewal]).map_err(update_err)?;
    d.signatures.clear();
    let answer = back_up_key(&file, downloads)?;
    let public = public_text(key.verifying_key().to_proto());
    write(store, NEXT_KEY, &file).await?;
    write(store, NEXT_KEY_PUBLIC, public.as_bytes()).await?;
    save(s, d).await?;
    Ok(answer)
}

async fn import(s: &mut Session, req: &Value, now: u64) -> Result<(), UiError> {
    let bytes = draft_bytes(s, req)?;
    let theirs: pb::KeyChangeDraft = decode_limited(&bytes).map_err(|_| UiError::BadUpdate)?;
    if let (Some(state), Ok(newest)) = (
        s.update.state.as_mut(),
        decode_limited::<pb::MasterSigned>(&theirs.newest_manifest),
    ) && state.accept_manifest(&newest, now).is_ok()
    {
        save_state(s.client.messenger().store(), state).await;
    }
    let state = state(s)?;
    let mine = draft(s).await;
    let renewals =
        merge_renewals(state.master_set(), &mine.renewals, &theirs.renewals).map_err(update_err)?;
    let mut both = pb::KeyChangeDraft {
        renewals,
        signatures: [mine.signatures, theirs.signatures].concat(),
        newest_manifest: Vec::new(),
    };
    // Signatures for fewer renewals do not fit the new set and fall away here.
    both.signatures = signed(state, &both)?.signatures;
    save(s, both).await
}

async fn sign(s: &Session, passphrase: &str) -> Result<(), UiError> {
    let state = state(s)?;
    let mut d = draft(s).await;
    let rotation = planned_rotation(state, &d.renewals).map_err(update_err)?;
    let file = read(s.client.messenger().store(), KEY)
        .await
        .ok_or(UiError::NotFound)?;
    let key = open_master_key(&file, passphrase).map_err(update_err)?;
    let index = state
        .master_set()
        .index_of(key.verifying_key())
        .ok_or(UiError::KeyNotInSet)?;
    let sig =
        sign_master_object(&key, index, &MasterObject::Rotation(rotation)).map_err(update_err)?;
    d.signatures.push(sig);
    d.signatures = signed(state, &d)?.signatures;
    save(s, d).await
}

/// Checks the change like every client will, then hands it to the network.
async fn publish(s: &mut Session) -> Result<(), UiError> {
    if !s.network.is_online() {
        return Err(UiError::NetworkUnavailable);
    }
    let d = draft(s).await;
    let state = s.update.state.as_mut().ok_or(UiError::NotAllowed)?;
    let change = signed(state, &d)?;
    state.accept_rotation(&change).map_err(update_err)?;
    save_state(s.client.messenger().store(), state).await;
    publish_release(s.client.net(), state).await;
    after_key_change(s).await;
    s.update.check_soon();
    Ok(())
}

/// The new set counts. The old key of this holder is deleted and the new one takes its place;
/// drafts signed with old keys are worthless.
pub async fn after_key_change(s: &Session) {
    let store = s.client.messenger().store();
    let next = read(store, NEXT_KEY_PUBLIC).await;
    let in_set = next
        .as_ref()
        .and_then(|p| std::str::from_utf8(p).ok())
        .is_some_and(|p| key_index(s, p).is_some());
    let mut gone = vec![DRAFT, crate::desktop_release::DRAFT];
    if in_set && let (Some(file), Some(public)) = (read(store, NEXT_KEY).await, next) {
        let saved = write(store, KEY, &file).await.is_ok()
            && write(store, KEY_PUBLIC, &public).await.is_ok();
        if saved {
            gone.extend([NEXT_KEY, NEXT_KEY_PUBLIC]);
        }
    }
    if delete(s, &gone).await.is_err() {
        tracing::warn!(event = "release.old_drafts_not_deleted");
    }
}

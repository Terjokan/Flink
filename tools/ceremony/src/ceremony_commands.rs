//! The ceremony commands. Every input file is untrusted and parsed with size limits.
use std::fmt::Write as _;
use std::io::BufRead;
use std::path::Path;

use data_encoding::HEXLOWER;
use flink_types::{decode_limited, encode_canonical, pb};
use flink_update::{
    MasterObject, MasterSet, SIGNATURES_REQUIRED, create_master_key, open_master_key,
    sign_master_object, verify_master_signed,
};
use serde_json::json;

use crate::manifest_input::ManifestInput;

type Res = Result<String, String>;

fn read(path: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|_| format!("cannot read {path}"))
}

fn read_text(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|_| format!("cannot read {path}"))
}

fn write(path: &str, bytes: &[u8]) -> Result<(), String> {
    if Path::new(path).exists() {
        return Err(format!("{path} exists; refusing to overwrite"));
    }
    std::fs::write(path, bytes).map_err(|_| format!("cannot write {path}"))
}

fn passphrase() -> Result<String, String> {
    if let Ok(p) = std::env::var("FLINK_CEREMONY_PASSPHRASE") {
        return Ok(p);
    }
    eprintln!("passphrase (input is shown; make sure nobody watches the screen):");
    let mut line = String::new();
    std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|_| "no passphrase")?;
    Ok(line.trim_end_matches(['\n', '\r']).to_owned())
}

fn confirm(what: &str) -> Result<(), String> {
    if std::env::var("FLINK_CEREMONY_YES").is_ok_and(|v| v == "1") {
        return Ok(());
    }
    eprintln!("{what}\nType SIGN to sign, anything else to stop:");
    let mut line = String::new();
    std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|_| "stopped")?;
    if line.trim() == "SIGN" {
        Ok(())
    } else {
        Err("stopped, nothing signed".into())
    }
}

fn set_from(path: &str) -> Result<MasterSet, String> {
    MasterSet::from_json(&read_text(path)?).map_err(|e| format!("{path}: {e}"))
}

fn summary(m: &pb::Manifest) -> String {
    let mut s = format!(
        "manifest {} for version {} (master set {}), created {}, expires {}",
        m.manifest_counter, m.app_version, m.master_set_id, m.created_at, m.expires_at
    );
    for a in &m.artifacts {
        let _ = write!(
            s,
            "\n  {}: {} bytes\n    sha256 {}\n    blake3 {}",
            a.platform,
            a.size,
            HEXLOWER.encode(&a.sha256),
            HEXLOWER.encode(&a.blake3)
        );
    }
    if m.next_master_set.is_some() {
        s.push_str("\n  ROTATES the master set to the next set listed in it");
    }
    s
}

pub fn run(args: &[String]) -> Res {
    let a: Vec<&str> = args.iter().map(String::as_str).collect();
    match a.as_slice() {
        ["keygen", dir] => keygen(dir),
        ["make-set", set_id, out, pubs @ ..] if pubs.len() == 9 => make_set(set_id, out, pubs),
        ["make-manifest", input, out] => make_manifest(input, out),
        ["sign-manifest", key, keys, body, out] => {
            sign(key, keys, body, out, pb::MasterObjectKind::Manifest)
        }
        ["make-rotation", keys, new_keys, created_at, out] => {
            make_rotation(keys, new_keys, created_at, out)
        }
        ["rotate", key, keys, body, out] => {
            sign(key, keys, body, out, pb::MasterObjectKind::Rotation)
        }
        ["combine", kind, body, out, sigs @ ..] => combine(kind, body, out, sigs),
        ["verify-manifest", keys, signed] => verify(keys, signed),
        _ => Err(
            "usage: see the top of tools/ceremony/src/main.rs or docs/KEY_HOLDER_GUIDE.md".into(),
        ),
    }
}

fn keygen(dir: &str) -> Res {
    let pass = passphrase()?;
    let (key, file) = create_master_key(&pass).map_err(|e| e.to_string())?;
    std::fs::create_dir_all(dir).map_err(|_| format!("cannot create {dir}"))?;
    let public = key.verifying_key().to_proto();
    let pub_json = json!({ "ed25519": HEXLOWER.encode(&public.ed25519), "ml_dsa_65": HEXLOWER.encode(&public.ml_dsa_65) });
    write(&format!("{dir}/master.key"), &file)?;
    write(
        &format!("{dir}/master.pub.json"),
        format!("{pub_json:#}\n").as_bytes(),
    )?;
    Ok(format!(
        "new master key in {dir}: keep master.key offline with two backups; send master.pub.json"
    ))
}

fn make_set(set_id: &str, out: &str, pubs: &[&str]) -> Res {
    let id: u64 = set_id.parse().map_err(|_| "set id must be a number")?;
    let mut keys = Vec::new();
    for p in pubs {
        let v: serde_json::Value =
            serde_json::from_str(&read_text(p)?).map_err(|_| format!("{p}: not JSON"))?;
        keys.push(v);
    }
    let json = json!({ "comment": "Master set from the key ceremony", "set_id": id, "keys": keys });
    let set = MasterSet::from_json(&json.to_string())
        .map_err(|e| format!("not nine distinct valid keys: {e}"))?;
    write(
        out,
        format!("{}\n", set.to_json("Master set from the key ceremony")).as_bytes(),
    )?;
    Ok(format!("master set {id} with 9 keys written to {out}"))
}

fn make_manifest(input: &str, out: &str) -> Res {
    let parsed: ManifestInput =
        serde_json::from_str(&read_text(input)?).map_err(|e| format!("{input}: {e}"))?;
    let base = Path::new(input).parent().unwrap_or(Path::new("."));
    let m = parsed.to_manifest(base)?;
    let bytes = encode_canonical(&m);
    decode_limited::<pb::Manifest>(&bytes).map_err(|_| "the manifest breaks a size limit")?;
    write(out, &bytes)?;
    Ok(summary(&m))
}

fn make_rotation(keys: &str, new_keys: &str, created_at: &str, out: &str) -> Res {
    let current = set_from(keys)?;
    let next = set_from(new_keys)?;
    if next.set_id <= current.set_id {
        return Err("the new set id must be higher than the current one".into());
    }
    let created_at = created_at
        .parse()
        .map_err(|_| "created_at must be a unix time")?;
    let r = pb::MasterRotation {
        from_set_id: current.set_id,
        next: Some(next.to_proto()),
        created_at,
        current_manifest: Vec::new(),
    };
    write(out, &encode_canonical(&r))?;
    Ok(format!(
        "rotation from set {} to set {} written to {out}",
        current.set_id, next.set_id
    ))
}

fn object_of(kind: pb::MasterObjectKind, body: &[u8]) -> Result<MasterObject, String> {
    match kind {
        pb::MasterObjectKind::Manifest => Ok(MasterObject::Manifest(
            decode_limited(body).map_err(|_| "not a valid manifest")?,
        )),
        pb::MasterObjectKind::Rotation => Ok(MasterObject::Rotation(
            decode_limited(body).map_err(|_| "not a valid rotation")?,
        )),
        pb::MasterObjectKind::Unspecified => Err("unknown kind".into()),
    }
}

fn sign(key_file: &str, keys: &str, body: &str, out: &str, kind: pb::MasterObjectKind) -> Res {
    let set = set_from(keys)?;
    let body = read(body)?;
    let object = object_of(kind, &body)?;
    // The signer signs the exact bytes it was given: refuse non-canonical input.
    if object.body() != body {
        return Err("the body is not in canonical form".into());
    }
    let what = match &object {
        MasterObject::Manifest(m) => summary(m),
        MasterObject::Rotation(r) => format!(
            "rotation from master set {} to set {}",
            r.from_set_id,
            r.next.as_ref().map_or(0, |n| n.set_id)
        ),
    };
    let key = open_master_key(&read(key_file)?, &passphrase()?).map_err(|e| e.to_string())?;
    let index = set
        .index_of(key.verifying_key())
        .ok_or("this key is not in the given master set")?;
    confirm(&format!(
        "{what}\nSign as key {index} of master set {}?",
        set.set_id
    ))?;
    let sig = sign_master_object(&key, index, &object).map_err(|e| e.to_string())?;
    write(out, &encode_canonical(&sig))?;
    Ok(format!("signature of key {index} written to {out}"))
}

fn combine(kind: &str, body: &str, out: &str, sigs: &[&str]) -> Res {
    let kind = match kind {
        "manifest" => pb::MasterObjectKind::Manifest,
        "rotation" => pb::MasterObjectKind::Rotation,
        _ => return Err("kind must be manifest or rotation".into()),
    };
    let body = read(body)?;
    object_of(kind, &body)?;
    let signatures = sigs
        .iter()
        .map(|p| {
            decode_limited::<pb::MasterSignature>(&read(p)?)
                .map_err(|_| format!("{p}: not a signature"))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let signed = pb::MasterSigned {
        kind: kind as i32,
        body,
        signatures,
    };
    write(out, &encode_canonical(&signed))?;
    Ok(format!("{} signatures combined into {out}", sigs.len()))
}

fn verify(keys: &str, signed: &str) -> Res {
    let set = set_from(keys)?;
    let signed: pb::MasterSigned =
        decode_limited(&read(signed)?).map_err(|_| "not a signed manifest")?;
    match verify_master_signed(&set, &signed).map_err(|e| {
        format!("INVALID: {e} (needs {SIGNATURES_REQUIRED} of 9 distinct valid signatures)")
    })? {
        MasterObject::Manifest(m) => Ok(format!("VALID\n{}", summary(&m))),
        MasterObject::Rotation(r) => Ok(format!("VALID rotation from set {}", r.from_set_id)),
    }
}

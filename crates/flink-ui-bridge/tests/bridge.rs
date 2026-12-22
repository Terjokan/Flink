// UI bridge: preview size checks read headers before any decoding; local commands answer
// from the store; unknown settings and malformed ids are refused; names stay plain text.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::too_many_lines)]

use flink_chat::Messenger;
use flink_store::BrowserStore;
use flink_ui_bridge::{UiError, image_info, local_command};
use futures_executor::block_on;
use serde_json::json;

fn png(w: u32, h: u32) -> Vec<u8> {
    let mut b = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
    b.extend_from_slice(&w.to_be_bytes());
    b.extend_from_slice(&h.to_be_bytes());
    b.extend_from_slice(&[8, 6, 0, 0, 0]);
    b
}

#[test]
fn image_headers() {
    assert_eq!(image_info(&png(4000, 5000)).unwrap().mime, "image/png");
    assert!(image_info(&png(5000, 4001)).is_none(), "over 20 megapixels");
    assert!(image_info(&png(0, 10)).is_none());
    assert!(image_info(&png(u32::MAX, u32::MAX)).is_none());
    let gif = [b"GIF89a".as_slice(), &[0x20, 0, 0x10, 0]].concat();
    assert_eq!(
        image_info(&gif).map(|i| (i.width, i.height)),
        Some((32, 16))
    );
    // JPEG: SOI, an APP0 segment, then SOF0 with height 300 and width 400.
    let jpeg = [
        0xFF, 0xD8, 0xFF, 0xE0, 0, 4, 0, 0, 0xFF, 0xC0, 0, 11, 8, 0x01, 0x2C, 0x01, 0x90, 3,
    ];
    assert_eq!(
        image_info(&jpeg).map(|i| (i.mime, i.width, i.height)),
        Some(("image/jpeg", 400, 300))
    );
    let mut vp8x = b"RIFF\0\0\0\0WEBPVP8X\0\0\0\0\0\0\0\0".to_vec();
    vp8x.extend_from_slice(&[99, 0, 0, 49, 0, 0]);
    assert_eq!(
        image_info(&vp8x).map(|i| (i.width, i.height)),
        Some((100, 50))
    );
    for junk in [b"<svg xmlns=".as_slice(), b"%PDF-1.7", b"", b"\xFF\xD8\xFF"] {
        assert!(image_info(junk).is_none());
    }
}

#[test]
fn local_commands() {
    block_on(async {
        let store = BrowserStore::create("passphrase for tests").unwrap();
        let mut m = Box::pin(Messenger::create(
            store,
            "<img src=x onerror=alert(1)>\u{202E}",
            "",
            1_800_000_000,
        ))
        .await
        .unwrap();
        let mut invite = None;
        let p = local_command(&mut m, &mut invite, "profile", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            p["name"], "<img src=x onerror=alert(1)>",
            "bidi control removed, text kept as text"
        );
        let link = p["inviteLink"].as_str().unwrap().to_owned();
        let again = local_command(&mut m, &mut invite, "profile", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again["inviteLink"], link.as_str(), "one invite per session");
        let preview = local_command(
            &mut m,
            &mut invite,
            "preview_invite",
            &json!({ "link": link }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(preview["accountId"], p["accountId"]);
        // Server addresses behind the invite do not change what the invite says.
        let with_servers = flink_chat::add_invite_servers(&link, &["/dns/a.example/tcp/1".into()]);
        assert_ne!(with_servers, link);
        assert_eq!(
            flink_chat::decode_invite_link(&with_servers).unwrap(),
            flink_chat::decode_invite_link(&link).unwrap()
        );
        let upper = local_command(
            &mut m,
            &mut invite,
            "preview_invite",
            &json!({ "link": link.to_ascii_uppercase() }),
        )
        .await
        .unwrap();
        assert!(upper.is_ok(), "QR codes carry the link in upper case");
        let bad = local_command(
            &mut m,
            &mut invite,
            "preview_invite",
            &json!({ "link": "flink:invite/AAAA" }),
        )
        .await
        .unwrap();
        assert_eq!(bad.err(), Some(UiError::BadInvite));

        let qr = local_command(&mut m, &mut invite, "invite_qr", &json!({}))
            .await
            .unwrap()
            .unwrap();
        let width = usize::try_from(qr["width"].as_u64().unwrap()).unwrap();
        assert_eq!(qr["modules"].as_array().unwrap().len(), width * width);

        let set = |k: &str, v: &str| json!({ "key": k, "value": v });
        assert!(
            local_command(&mut m, &mut invite, "set_setting", &set("lang", "de"))
                .await
                .unwrap()
                .is_ok()
        );
        assert!(
            local_command(
                &mut m,
                &mut invite,
                "set_setting",
                &set("retention_days", "30")
            )
            .await
            .unwrap()
            .is_ok()
        );
        for (k, v) in [
            ("evil", "1"),
            ("lang", "<b>"),
            ("lang", "aaaaaaaaaaaaaaaaaaaa"),
            ("retention_days", "x"),
        ] {
            assert_eq!(
                local_command(&mut m, &mut invite, "set_setting", &set(k, v))
                    .await
                    .unwrap()
                    .err(),
                Some(UiError::NotAllowed),
                "{k}={v}"
            );
        }
        let s = local_command(&mut m, &mut invite, "get_settings", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                s["lang"].as_str(),
                s["retention_days"].as_str(),
                s["big_text"].as_str()
            ),
            (Some("de"), Some("30"), Some("0"))
        );

        assert_eq!(
            local_command(&mut m, &mut invite, "contacts", &json!({}))
                .await
                .unwrap()
                .unwrap(),
            json!([])
        );
        assert_eq!(
            local_command(&mut m, &mut invite, "history", &json!({ "id": "zz" }))
                .await
                .unwrap()
                .err(),
            Some(UiError::NotAllowed)
        );
        let none = local_command(
            &mut m,
            &mut invite,
            "history",
            &json!({ "id": "00".repeat(32) }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(none, json!([]));
        assert!(
            local_command(&mut m, &mut invite, "send_text", &json!({}))
                .await
                .is_none(),
            "network commands belong to the shell"
        );
        let rc = local_command(&mut m, &mut invite, "recovery_code", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert!(rc["code"].as_str().unwrap().len() > 40);
    });
}

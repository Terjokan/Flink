//! flink-cli: command line test client (spec M6). Not a product UI: it prints contact names and
//! messages as plain sanitised text, nothing else.
//!
//! Usage: FLINK_CLI_PASSPHRASE=... flink-cli <data dir> <bootstrap multiaddr with /p2p/id> [name]
//! Commands: invite | add <link> | accept <n> | send <n> <text> | contacts | safety <n> |
//!           verified <n> | quit
#![forbid(unsafe_code)]

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::time::Duration;

use flink_chat::{
    ChatEvent, Messenger, encode_invite_link, sanitize_display_name, strip_unsafe_chars,
};
use flink_core::{FlinkClient, create_runtime, now_unix};
use flink_net::{Multiaddr, NetConfig, PeerId, identity};
use flink_store::{KeyProtection, SqlStore, Store, Table, create_database_key, load_database_key};
use tokio::sync::mpsc;

const NODE_KEY: &[u8] = b"cli:node_key";

fn fail(msg: &str) -> ! {
    eprintln!("flink-cli: {msg}");
    std::process::exit(1);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (Some(dir), Some(boot)) = (args.get(1), args.get(2)) else {
        fail("usage: flink-cli <data dir> <bootstrap multiaddr> [name]");
    };
    let name = args
        .get(3)
        .cloned()
        .unwrap_or_else(|| "Flink CLI".to_owned());
    let dir = PathBuf::from(dir);
    let boot: Multiaddr = boot
        .parse()
        .unwrap_or_else(|_| fail("bootstrap address is not a multiaddr"));
    let (lines_tx, lines_rx) = mpsc::channel::<String>(16);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if lines_tx.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let worker = std::thread::Builder::new()
        .stack_size(flink_core::STACK_SIZE)
        .spawn(move || {
            let runtime = create_runtime().unwrap_or_else(|_| fail("no runtime"));
            runtime.block_on(run(&dir, boot, &name, lines_rx));
        })
        .unwrap_or_else(|_| fail("no thread"));
    let _ = worker.join();
}

fn open_store(dir: &Path) -> SqlStore {
    let pass =
        std::env::var("FLINK_CLI_PASSPHRASE").unwrap_or_else(|_| fail("set FLINK_CLI_PASSPHRASE"));
    std::fs::create_dir_all(dir).unwrap_or_else(|_| fail("cannot create data dir"));
    let key = load_database_key(dir, Some(&pass))
        .or_else(|_| create_database_key(dir, KeyProtection::PassphraseOnly, Some(&pass)))
        .unwrap_or_else(|_| fail("cannot open the database key (wrong passphrase?)"));
    SqlStore::open(&dir.join("flink.db"), &key).unwrap_or_else(|_| fail("cannot open the database"))
}

async fn node_key(store: &SqlStore) -> identity::Keypair {
    if let Ok(Some(bytes)) = store.get(Table::Settings, NODE_KEY).await
        && let Ok(k) = identity::Keypair::from_protobuf_encoding(&bytes)
    {
        return k;
    }
    let k = identity::Keypair::generate_ed25519();
    let bytes = k
        .to_protobuf_encoding()
        .unwrap_or_else(|_| fail("node key"));
    store
        .put(Table::Settings, NODE_KEY, &bytes)
        .await
        .unwrap_or_else(|_| fail("cannot save node key"));
    k
}

async fn run(dir: &Path, boot: Multiaddr, name: &str, mut lines: mpsc::Receiver<String>) {
    let store = open_store(dir);
    let keypair = node_key(&store).await;
    let peer = keypair.public().to_peer_id();
    let loaded = Box::pin(Messenger::load(store)).await;
    let messenger = if let Ok(m) = loaded {
        m
    } else {
        let store = open_store(dir);
        Box::pin(Messenger::create(
            store,
            name,
            &peer.to_string(),
            now_unix(),
        ))
        .await
        .unwrap_or_else(|e| fail(&e.to_string()))
    };
    let mut config = NetConfig::new(
        keypair,
        vec![
            "/ip4/0.0.0.0/tcp/0"
                .parse()
                .unwrap_or_else(|_| Multiaddr::empty()),
        ],
    );
    config.dht_server = false;
    let (handle, inbound) = flink_net::start_node(config)
        .await
        .unwrap_or_else(|e| fail(&e.to_string()));
    let boot_peer = boot.iter().find_map(|p| match p {
        flink_net::Protocol::P2p(id) => Some(id),
        _ => None,
    });
    let Some(boot_peer): Option<PeerId> = boot_peer else {
        fail("bootstrap address needs /p2p/<peer id>")
    };
    let joined = async {
        handle.add_peer(boot_peer, boot.clone()).await?;
        handle.dial(boot).await?;
        handle.handshake(boot_peer).await?;
        handle.bootstrap().await
    };
    if let Err(e) = joined.await {
        fail(&format!("cannot join the network: {e}"));
    }
    let mut client =
        FlinkClient::new(messenger, handle, inbound).unwrap_or_else(|e| fail(&e.to_string()));
    if let Err(e) = client.register_mailboxes(now_unix()).await {
        eprintln!("mailboxes: {e}");
    }
    if let Err(e) = client.announce(now_unix()).await {
        eprintln!("announce: {e}");
    }
    println!("online as {peer}. Type 'help'.");
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            line = lines.recv() => {
                let Some(line) = line else { break };
                if !on_command(&mut client, line.trim()).await {
                    break;
                }
            }
            _ = tick.tick() => match client.receive(now_unix()).await {
                Ok(events) => events.iter().for_each(print_event),
                Err(e) => eprintln!("receive: {e}"),
            },
        }
    }
    client.net().shutdown().await;
}

fn print_event(e: &ChatEvent) {
    match e {
        ChatEvent::ContactRequest {
            display_name,
            safety_code,
            ..
        } => {
            println!(
                "contact request from {} (safety code {safety_code}); use 'contacts' and 'accept <n>'",
                sanitize_display_name(display_name)
            );
        }
        ChatEvent::ContactReady { .. } => println!("contact accepted"),
        ChatEvent::Message {
            account_id, text, ..
        } => {
            println!("[{}] {}", hex8(account_id), strip_unsafe_chars(text, true));
        }
        ChatEvent::Delivered { message_ids, .. } => println!("delivered: {}", message_ids.len()),
        ChatEvent::Call { account_id, .. } => {
            println!("[{}] call signal (calls need the app)", hex8(account_id));
        }
        ChatEvent::FileOffered {
            account_id,
            name,
            size,
            ..
        } => {
            println!("[{}] file '{name}' ({size} bytes)", hex8(account_id));
        }
        ChatEvent::GroupMessage {
            group_id,
            account_id,
            text,
            ..
        } => {
            println!(
                "[group {} | {}] {}",
                hex8(group_id),
                hex8(account_id),
                strip_unsafe_chars(text, true)
            );
        }
        ChatEvent::GroupUpdated {
            group_id,
            epoch,
            title,
            member,
        } => {
            println!(
                "group {} '{}' now at epoch {epoch} (member: {member})",
                hex8(group_id),
                strip_unsafe_chars(title, false)
            );
        }
        ChatEvent::SentElsewhere {
            to_account, text, ..
        } => println!(
            "[you -> {}] {}",
            hex8(to_account),
            strip_unsafe_chars(text, true)
        ),
        ChatEvent::DevicesChanged { account_id } => {
            println!("devices of {} changed", hex8(account_id));
        }
        ChatEvent::ThisDeviceRevoked => println!("this device was removed from the account"),
        ChatEvent::Other { .. } => {}
    }
}

fn hex8(id: &[u8; 32]) -> String {
    data_encoding::HEXLOWER.encode(id.get(..4).unwrap_or_default())
}

async fn contact_id(client: &FlinkClient<SqlStore>, n: &str) -> Option<[u8; 32]> {
    let index: usize = n.parse().ok()?;
    let contacts = client.messenger().contacts().await.ok()?;
    let c = contacts.get(index)?;
    let key = flink_crypto::HybridVerifyingKey::try_from_proto(c.account_key.as_ref()?).ok()?;
    Some(key.account_id())
}

async fn on_command(client: &mut FlinkClient<SqlStore>, line: &str) -> bool {
    let (cmd, rest) = line.split_once(' ').unwrap_or((line, ""));
    let now = now_unix();
    let result: Result<String, String> = match cmd {
        "quit" | "exit" => return false,
        "help" => Ok("invite | add <link> | accept <n> | send <n> <text> | contacts | safety <n> | verified <n> | quit".into()),
        "invite" => client.messenger_mut().create_invite().await.map(|i| encode_invite_link(&i)).map_err(|e| e.to_string()),
        "add" => client.add_contact_from_link(rest.trim(), now).await.map(|id| format!("request sent to {}", hex8(&id))).map_err(|e| e.to_string()),
        "contacts" => match client.messenger().contacts().await {
            Ok(list) => Ok(list
                .iter()
                .enumerate()
                .map(|(i, c)| format!("{i}: {} state={} verified={}", sanitize_display_name(&c.display_name), c.state, c.verified))
                .collect::<Vec<_>>()
                .join("\n")),
            Err(e) => Err(e.to_string()),
        },
        "accept" | "safety" | "verified" | "send" => {
            let (n, text) = rest.split_once(' ').unwrap_or((rest, ""));
            match contact_id(client, n).await {
                None => Err("no such contact".into()),
                Some(id) => match cmd {
                    "accept" => client.accept_contact(&id, now).await.map(|_| "accepted".into()).map_err(|e| e.to_string()),
                    "safety" => client.messenger().safety_code(&id).await.map_err(|e| e.to_string()),
                    "verified" => client.messenger_mut().mark_verified(&id).await.map(|()| "marked as verified".into()).map_err(|e| e.to_string()),
                    _ => client.send_text(&id, text, now).await.map(|_| "sent".into()).map_err(|e| e.to_string()),
                },
            }
        }
        "" => Ok(String::new()),
        _ => Err("unknown command; type 'help'".into()),
    };
    match result {
        Ok(s) if !s.is_empty() => println!("{s}"),
        Ok(_) => {}
        Err(e) => println!("error: {e}"),
    }
    true
}

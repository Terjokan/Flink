//! What the core answers. The same JSON as for the browser UI (`ui/src/core_api.ts`).
use serde::Deserialize;

#[derive(Deserialize, Default, Clone)]
pub struct Status {
    pub account: bool,
    pub locked: bool,
    pub password: bool,
}

#[derive(Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Profile {
    pub name: String,
    pub account_id: String,
    pub invite_link: String,
}

#[derive(Deserialize, Clone, PartialEq)]
pub struct Contact {
    pub id: String,
    pub name: String,
    pub state: String,
    pub verified: bool,
}

#[derive(Deserialize, Clone, PartialEq)]
pub struct Member {
    pub id: String,
    pub admin: bool,
}

#[derive(Deserialize, Clone, PartialEq)]
pub struct Group {
    pub id: String,
    pub title: String,
    pub member: bool,
    pub members: Vec<Member>,
}

#[derive(Deserialize, Clone, PartialEq)]
pub struct FileInfo {
    pub name: String,
    pub size: u64,
    pub mime: String,
}

#[derive(Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub outgoing: bool,
    pub text: String,
    pub sent_at: i64,
    pub delivered: bool,
    pub arrived: usize,
    pub waiting: bool,
    pub failed: bool,
    pub hidden: bool,
    pub sender: String,
    pub file: Option<FileInfo>,
}

#[derive(Deserialize, Clone)]
pub struct Chat {
    pub id: String,
    pub last: Option<Message>,
    pub unread: u32,
}

#[derive(Deserialize, Clone)]
pub struct Server {
    pub id: String,
    pub address: String,
    pub online: bool,
    pub removable: bool,
}

#[derive(Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Network {
    pub online: bool,
    pub servers: Vec<Server>,
    pub hosting: bool,
    pub host_port: Option<u16>,
    pub host_addresses: Vec<String>,
    pub public_host: String,
    /// "off", "home" (nobody outside can reach this computer) or "member".
    pub helping: String,
    pub members: usize,
}

#[derive(Deserialize, Default, Clone)]
#[serde(default)]
pub struct Update {
    pub enabled: bool,
    pub version: String,
    pub latest: Option<String>,
    pub critical: bool,
    pub sha256: Option<String>,
    pub signers: Vec<u8>,
    pub stale: bool,
    pub phase: String,
    pub progress: f32,
}

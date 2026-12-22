//! Mailboxes on disk: `<dir>/<mailbox id>/box` (owner, tokens) and one file per waiting
//! envelope, named by its id. Everything in them is what the network sent: sealed envelopes and
//! hashes, nothing readable.
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use flink_types::{decode_limited, encode_canonical, pb};

use crate::MailboxError;

const RECORD: &str = "box";

pub(crate) struct MailboxFiles {
    dir: PathBuf,
}

/// Writes a file so that after a crash it is there completely or not at all.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), MailboxError> {
    let tmp = path.with_extension("tmp");
    let write = || -> std::io::Result<()> {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        fs::rename(&tmp, path)
    };
    write().map_err(|_| MailboxError::Io)
}

impl MailboxFiles {
    pub fn open(dir: &Path) -> Result<Self, MailboxError> {
        fs::create_dir_all(dir).map_err(|_| MailboxError::Io)?;
        Ok(Self {
            dir: dir.to_path_buf(),
        })
    }

    fn folder(&self, mailbox: &[u8; 32]) -> PathBuf {
        self.dir.join(HEXLOWER.encode(mailbox))
    }

    /// Every readable mailbox with its envelope frames.
    pub fn load(&self) -> Vec<(pb::HeldMailbox, Vec<Vec<u8>>)> {
        let mut out = Vec::new();
        for folder in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            let path = folder.path();
            let Some(record) = fs::read(path.join(RECORD))
                .ok()
                .and_then(|b| decode_limited::<pb::HeldMailbox>(&b).ok())
            else {
                tracing::warn!(event = "mailbox.file_skipped");
                continue;
            };
            let frames = fs::read_dir(&path)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|f| f.file_name().len() == 64)
                .filter_map(|f| fs::read(f.path()).ok())
                .collect();
            out.push((record, frames));
        }
        out
    }

    pub fn write_mailbox(&self, id: &[u8; 32], m: &pb::HeldMailbox) -> Result<(), MailboxError> {
        let folder = self.folder(id);
        fs::create_dir_all(&folder).map_err(|_| MailboxError::Io)?;
        write_atomic(&folder.join(RECORD), &encode_canonical(m))
    }

    pub fn write_envelope(
        &self,
        mailbox: &[u8; 32],
        id: &[u8; 32],
        frame: &[u8],
    ) -> Result<(), MailboxError> {
        write_atomic(&self.folder(mailbox).join(HEXLOWER.encode(id)), frame)
    }

    pub fn remove_envelope(&self, mailbox: &[u8; 32], id: &[u8; 32]) {
        let _ = fs::remove_file(self.folder(mailbox).join(HEXLOWER.encode(id)));
    }

    pub fn remove_mailbox(&self, id: &[u8; 32]) {
        let _ = fs::remove_dir_all(self.folder(id));
    }
}

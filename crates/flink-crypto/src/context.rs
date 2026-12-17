/// Domain-separation table (spec section 5). Every HKDF, every hash used for signing and every
/// signature carries exactly one of these strings, and no string is used for two purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Context {
    AccountEd25519Seed,
    AccountMlDsaSeed,
    DeviceEd25519Seed,
    DeviceMlDsaSeed,
    AccountId,
    SafetyCode,
    RecoveryChecksum,
    DeviceCertificate,
    DeviceRevocation,
    MailboxAuth,
    MailboxId,
    SendTokenHash,
    NameClaim,
    GroupState,
    EpochRoot,
    WitnessEpochRoot,
    PrekeyBundle,
    Handshake,
    Manifest,
    MasterRotation,
    StorageKey,
    StorageRecord,
    FileChunk,
    CallFrameKey,
    DeviceLinkMatchCode,
    StorageProof,
    BlobId,
    EnvelopeId,
    NamePow,
    MailboxPow,
    NodePow,
    MailboxOwnerEd25519Seed,
    MailboxOwnerMlDsaSeed,
    RegistryEd25519Seed,
    RegistryMlDsaSeed,
    RegistryVrfSeed,
    WitnessEd25519Seed,
    WitnessMlDsaSeed,
    DeviceLinkKey,
    GroupSendToken,
    ContactSendToken,
    GroupDistributionId,
    DeviceList,
    ChunkHash,
    BlobPow,
    MasterEd25519Seed,
    MasterMlDsaSeed,
}

impl Context {
    /// Every context, for the uniqueness test.
    pub const ALL: [Context; 47] = [
        Self::AccountEd25519Seed,
        Self::AccountMlDsaSeed,
        Self::DeviceEd25519Seed,
        Self::DeviceMlDsaSeed,
        Self::AccountId,
        Self::SafetyCode,
        Self::RecoveryChecksum,
        Self::DeviceCertificate,
        Self::DeviceRevocation,
        Self::MailboxAuth,
        Self::MailboxId,
        Self::SendTokenHash,
        Self::NameClaim,
        Self::GroupState,
        Self::EpochRoot,
        Self::WitnessEpochRoot,
        Self::PrekeyBundle,
        Self::Handshake,
        Self::Manifest,
        Self::MasterRotation,
        Self::StorageKey,
        Self::StorageRecord,
        Self::FileChunk,
        Self::CallFrameKey,
        Self::DeviceLinkMatchCode,
        Self::StorageProof,
        Self::BlobId,
        Self::EnvelopeId,
        Self::NamePow,
        Self::MailboxPow,
        Self::NodePow,
        Self::MailboxOwnerEd25519Seed,
        Self::MailboxOwnerMlDsaSeed,
        Self::RegistryEd25519Seed,
        Self::RegistryMlDsaSeed,
        Self::RegistryVrfSeed,
        Self::WitnessEd25519Seed,
        Self::WitnessMlDsaSeed,
        Self::DeviceLinkKey,
        Self::GroupSendToken,
        Self::ContactSendToken,
        Self::GroupDistributionId,
        Self::DeviceList,
        Self::ChunkHash,
        Self::BlobPow,
        Self::MasterEd25519Seed,
        Self::MasterMlDsaSeed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AccountEd25519Seed => "flink/v1/account-ed25519-seed",
            Self::AccountMlDsaSeed => "flink/v1/account-ml-dsa-65-seed",
            Self::DeviceEd25519Seed => "flink/v1/device-ed25519-seed",
            Self::DeviceMlDsaSeed => "flink/v1/device-ml-dsa-65-seed",
            Self::AccountId => "flink/v1/account-id",
            Self::SafetyCode => "flink/v1/safety-code",
            Self::RecoveryChecksum => "flink/v1/recovery-checksum",
            Self::DeviceCertificate => "flink/v1/device-certificate",
            Self::DeviceRevocation => "flink/v1/device-revocation",
            Self::MailboxAuth => "flink/v1/mailbox-auth",
            Self::MailboxId => "flink/v1/mailbox-id",
            Self::SendTokenHash => "flink/v1/send-token-hash",
            Self::NameClaim => "flink/v1/name-claim",
            Self::GroupState => "flink/v1/group-state",
            Self::EpochRoot => "flink/v1/epoch-root",
            Self::WitnessEpochRoot => "flink/v1/witness-epoch-root",
            Self::PrekeyBundle => "flink/v1/prekey-bundle",
            Self::Handshake => "flink/v1/handshake",
            Self::Manifest => "flink/v1/manifest",
            Self::MasterRotation => "flink/v1/master-rotation",
            Self::StorageKey => "flink/v1/storage-key",
            Self::StorageRecord => "flink/v1/storage-record",
            Self::FileChunk => "flink/v1/file-chunk",
            Self::CallFrameKey => "flink/v1/call-frame-key",
            Self::DeviceLinkMatchCode => "flink/v1/device-link-match-code",
            Self::StorageProof => "flink/v1/storage-proof",
            Self::BlobId => "flink/v1/blob-id",
            Self::EnvelopeId => "flink/v1/envelope-id",
            Self::NamePow => "flink/v1/name-pow",
            Self::MailboxPow => "flink/v1/mailbox-pow",
            Self::NodePow => "flink/v1/node-pow",
            Self::MailboxOwnerEd25519Seed => "flink/v1/mailbox-owner-ed25519-seed",
            Self::MailboxOwnerMlDsaSeed => "flink/v1/mailbox-owner-ml-dsa-65-seed",
            Self::RegistryEd25519Seed => "flink/v1/registry-ed25519-seed",
            Self::RegistryMlDsaSeed => "flink/v1/registry-ml-dsa-65-seed",
            Self::RegistryVrfSeed => "flink/v1/registry-vrf-seed",
            Self::WitnessEd25519Seed => "flink/v1/witness-ed25519-seed",
            Self::WitnessMlDsaSeed => "flink/v1/witness-ml-dsa-65-seed",
            Self::DeviceLinkKey => "flink/v1/device-link-key",
            Self::GroupSendToken => "flink/v1/group-send-token",
            Self::ContactSendToken => "flink/v1/contact-send-token",
            Self::GroupDistributionId => "flink/v1/group-distribution-id",
            Self::DeviceList => "flink/v1/device-list",
            Self::ChunkHash => "flink/v1/chunk-hash",
            Self::BlobPow => "flink/v1/blob-pow",
            Self::MasterEd25519Seed => "flink/v1/master-ed25519-seed",
            Self::MasterMlDsaSeed => "flink/v1/master-ml-dsa-65-seed",
        }
    }

    pub fn as_bytes(self) -> &'static [u8] {
        self.as_str().as_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn contexts_are_unique_and_well_formed() {
        let mut seen = HashSet::new();
        for c in Context::ALL {
            let s = c.as_str();
            assert!(s.starts_with("flink/v1/"), "{s}");
            assert!(s.len() <= 64, "{s}");
            assert!(seen.insert(s), "duplicate context {s}");
        }
    }
}

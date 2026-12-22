use flink_chat::ChatError;

/// Error codes the UI turns into a human sentence (ui/i18n, "error.<code>").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiError {
    NetworkUnavailable,
    BadInvite,
    WrongPassphrase,
    NotAllowed,
    TooLarge,
    NotFound,
    BadRecoveryCode,
    /// This computer has no keychain, so the account needs a passphrase.
    PassphraseNeeded,
    /// Not a server address.
    BadServer,
    /// The server did not answer.
    ServerUnreachable,
    /// The invited person's keys are not in our network.
    ContactUnreachable,
    /// Passwords and emergency codes need more characters.
    ShortPassword,
    /// The password and the emergency code must differ.
    CodeInUse,
    /// Not an update draft, or one that is older than what is published.
    BadUpdate,
    /// This key is not one of the nine in this build.
    KeyNotInSet,
    /// Files would show the address of this device to those who keep them.
    AnonymousFiles,
    Failed,
}

impl UiError {
    pub fn code(self) -> &'static str {
        match self {
            Self::NetworkUnavailable => "network_unavailable",
            Self::BadInvite => "bad_invite",
            Self::WrongPassphrase => "wrong_passphrase",
            Self::NotAllowed => "not_allowed",
            Self::TooLarge => "too_large",
            Self::NotFound => "not_found",
            Self::BadRecoveryCode => "bad_recovery_code",
            Self::PassphraseNeeded => "passphrase_needed",
            Self::BadServer => "bad_server",
            Self::ServerUnreachable => "server_unreachable",
            Self::ContactUnreachable => "contact_unreachable",
            Self::ShortPassword => "short_password",
            Self::CodeInUse => "code_in_use",
            Self::BadUpdate => "bad_update",
            Self::KeyNotInSet => "key_not_in_set",
            Self::AnonymousFiles => "anonymous_files",
            Self::Failed => "failed",
        }
    }
}

impl From<ChatError> for UiError {
    fn from(e: ChatError) -> Self {
        tracing::warn!(event = "ui.command_failed", error = %e);
        match e {
            ChatError::BadInvite => Self::BadInvite,
            ChatError::UnknownContact => Self::NotFound,
            ChatError::TooLong => Self::TooLarge,
            ChatError::NotAllowed => Self::NotAllowed,
            ChatError::BadRecoveryCode => Self::BadRecoveryCode,
            _ => Self::Failed,
        }
    }
}

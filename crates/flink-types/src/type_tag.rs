/// Type tags of signed structures. Part of every signed payload, so a signature over one
/// type can never be accepted as another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum TypeTag {
    DeviceCertificate = 1,
    DeviceRevocation = 2,
    MailboxAuth = 3,
    NameClaim = 4,
    GroupState = 5,
    EpochRoot = 6,
    PrekeyBundle = 7,
    Handshake = 8,
    WitnessEpochRoot = 9,
    DeviceList = 10,
}

impl TypeTag {
    pub fn try_from_u32(v: u32) -> Option<Self> {
        match v {
            1 => Some(Self::DeviceCertificate),
            2 => Some(Self::DeviceRevocation),
            3 => Some(Self::MailboxAuth),
            4 => Some(Self::NameClaim),
            5 => Some(Self::GroupState),
            6 => Some(Self::EpochRoot),
            7 => Some(Self::PrekeyBundle),
            8 => Some(Self::Handshake),
            9 => Some(Self::WitnessEpochRoot),
            10 => Some(Self::DeviceList),
            _ => None,
        }
    }

    pub fn as_u32(self) -> u32 {
        self as u32
    }
}

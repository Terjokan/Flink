//! The parts of TURN that `stun-types` leaves to its users: methods, attributes, channel data.
use std::net::SocketAddr;

use stun_types::attribute::{Attribute as _, AttributeType, RawAttribute, XorSocketAddr};
use stun_types::message::{
    IntegrityAlgorithm, IntegrityKey, LongTermKeyCredentials, Message, MessageIntegrityCredentials,
    MessageWrite, MessageWriteExt, MessageWriteVec, Method,
};

pub const REALM: &str = "flink";

pub const ALLOCATE: Method = Method::new(0x003);
pub const REFRESH: Method = Method::new(0x004);
pub const SEND: Method = Method::new(0x006);
pub const DATA: Method = Method::new(0x007);
pub const CREATE_PERMISSION: Method = Method::new(0x008);
pub const CHANNEL_BIND: Method = Method::new(0x009);

pub const ATTR_CHANNEL: AttributeType = AttributeType::new(0x000C);
pub const ATTR_LIFETIME: AttributeType = AttributeType::new(0x000D);
pub const ATTR_PEER: AttributeType = AttributeType::new(0x0012);
pub const ATTR_DATA: AttributeType = AttributeType::new(0x0013);
pub const ATTR_RELAYED: AttributeType = AttributeType::new(0x0016);
pub const ATTR_TRANSPORT: AttributeType = AttributeType::new(0x0019);
/// UDP, in the first of four bytes.
pub const TRANSPORT_UDP: [u8; 4] = [17, 0, 0, 0];

pub const CHANNELS: std::ops::RangeInclusive<u16> = 0x4000..=0x4FFF;

pub fn put(m: &mut MessageWriteVec, kind: AttributeType, data: &[u8]) {
    // Fails only for an attribute that is already there or after the signature.
    let _ = m.add_attribute(&RawAttribute::new(kind, data));
}

pub fn put_address(m: &mut MessageWriteVec, kind: AttributeType, addr: SocketAddr) {
    let id = m.transaction_id();
    let _ = m.add_attribute(&XorSocketAddr::new(addr, id).to_raw(kind));
}

pub fn address(m: &Message<'_>, kind: AttributeType) -> Option<SocketAddr> {
    addresses(m, kind).next()
}

pub fn addresses(m: &Message<'_>, kind: AttributeType) -> impl Iterator<Item = SocketAddr> {
    let id = m.transaction_id();
    m.iter_attributes()
        .filter(move |(_, a)| a.get_type() == kind)
        .filter_map(move |(_, a)| Some(XorSocketAddr::from_raw(&a).ok()?.addr(id)))
}

/// The first four bytes of an attribute as a number (lifetime, channel).
pub fn number(m: &Message<'_>, kind: AttributeType) -> Option<u32> {
    let a = m.raw_attribute(kind)?;
    let b = a.value.get(..4)?.try_into().ok()?;
    Some(u32::from_be_bytes(b))
}

pub fn channel_of(m: &Message<'_>) -> Option<u16> {
    let n = u16::try_from(number(m, ATTR_CHANNEL)? >> 16).ok()?;
    CHANNELS.contains(&n).then_some(n)
}

pub fn credentials(username: &str, password: &str) -> MessageIntegrityCredentials {
    LongTermKeyCredentials::new(username.into(), password.into(), REALM.into()).into()
}

pub fn sign(mut m: MessageWriteVec, key: &IntegrityKey) -> Vec<u8> {
    let _ = m.add_message_integrity_with_key(key, IntegrityAlgorithm::Sha1);
    m.finish()
}

pub fn channel_data(channel: u16, data: &[u8]) -> Vec<u8> {
    let len = u16::try_from(data.len()).unwrap_or(0);
    [&channel.to_be_bytes(), &len.to_be_bytes(), data].concat()
}

/// Channel and content, if this is channel data (STUN messages start with two zero bits).
pub fn parse_channel_data(packet: &[u8]) -> Option<(u16, &[u8])> {
    let [a, b, c, d, rest @ ..] = packet else {
        return None;
    };
    let channel = u16::from_be_bytes([*a, *b]);
    let data = rest.get(..usize::from(u16::from_be_bytes([*c, *d])))?;
    CHANNELS.contains(&channel).then_some((channel, data))
}

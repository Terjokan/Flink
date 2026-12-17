// RPC frame parsing (length prefix, kind, per-kind size limit) on requests and responses.
#![no_main]
use flink_net::FrameCodec;
use libfuzzer_sys::fuzz_target;
use libp2p::StreamProtocol;
use libp2p::request_response::Codec;

fuzz_target!(|data: &[u8]| {
    let proto = StreamProtocol::new("/flink/1/rpc");
    let mut codec = FrameCodec;
    let mut io = futures::io::Cursor::new(data.to_vec());
    let _ = futures::executor::block_on(codec.read_request(&proto, &mut io));
    let mut io = futures::io::Cursor::new(data.to_vec());
    let _ = futures::executor::block_on(codec.read_response(&proto, &mut io));
});

use solana_perf::packet::PacketRef;

use crate::packet::{Meta as ProtoMeta, Packet as ProtoPacket, PacketFlags as ProtoPacketFlags};

pub fn packet_to_proto_packet_with_revshare(
    p: PacketRef<'_>,
    revshare_address: Option<&str>,
) -> Option<ProtoPacket> {
    let revshare = revshare_address.unwrap_or_default();
    Some(ProtoPacket {
        data: p.data(..)?.to_vec(),
        meta: Some(ProtoMeta {
            size: p.meta().size as u64,
            addr: p.meta().addr.to_string(),
            port: p.meta().port as u32,
            flags: Some(ProtoPacketFlags {
                discard: p.meta().discard(),
                forwarded: p.meta().forwarded(),
                repair: p.meta().repair(),
                simple_vote_tx: p.meta().is_simple_vote_tx(),
                tracer_packet: false,
                from_staked_node: p.meta().is_from_staked_node(),
            }),
            sender_stake: 0,
            revshare_address: revshare.to_string(),
        }),
        revshare_address: revshare.to_string(),
    })
}

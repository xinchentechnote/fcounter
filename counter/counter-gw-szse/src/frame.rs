//! SZSE 帧流式切分（8B 头：MsgType u32 + BodyLength u32，大端 + body + 校验和 i32）。

use binary_codec::BinaryCodec;
use bytes::{Bytes, BytesMut};
use szse_binary::szse_binary::{SzseBinary, SzseBinaryBodyEnum};

/// SZSE 帧头长度（MsgType + BodyLength）。
pub const SZSE_HEADER_LEN: usize = 4 + 4;
/// 校验和尾长（i32）。
pub const SZSE_CHECKSUM_LEN: usize = 4;

/// 缓冲区够一整帧时返回总帧长；否则 None。
pub fn frame_len(buf: &[u8]) -> Option<usize> {
    if buf.len() < SZSE_HEADER_LEN {
        return None;
    }
    let body_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    Some(SZSE_HEADER_LEN + body_len + SZSE_CHECKSUM_LEN)
}

/// 从缓冲区切出一帧并解码（半帧不消费返回 None）。
pub fn decode_frame(buf: &mut BytesMut) -> Option<(SzseBinary, usize)> {
    let total = frame_len(buf)?;
    if buf.len() < total {
        return None;
    }
    let raw: Bytes = buf.split_to(total).freeze();
    // 校验和：字节累加 mod 256（fin-proto SzsebinChecksumService 同源；M2 宽松 debug 断言）
    let cs_expected = i32::from_be_bytes(raw[raw.len() - 4..].try_into().unwrap());
    let payload = &raw[..raw.len() - SZSE_CHECKSUM_LEN];
    let cs_actual = szse_checksum(payload);
    debug_assert_eq!(cs_expected, cs_actual, "校验和失败");
    let mut frame = raw;
    let mut out = SzseBinary::decode(&mut frame).expect("长度已保证，解码必成");
    out.checksum = cs_expected;
    Some((out, total))
}

/// SZSE_BIN 校验和：字节累加 mod 256。
fn szse_checksum(data: &[u8]) -> i32 {
    (data.iter().fold(0i32, |acc, &b| acc.wrapping_add(b as i32)) % 256) & 0xFF
}

/// 编码整帧。
pub fn encode_frame(msg: &SzseBinary, out: &mut BytesMut) {
    msg.encode(out);
}

/// 便捷构造根消息。
pub fn root(msg_type: u32, body: SzseBinaryBodyEnum) -> SzseBinary {
    SzseBinary {
        msg_type,
        body_length: 0,
        body,
        checksum: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use szse_binary::heartbeat::Heartbeat;
    use szse_binary::platform_state_info::PlatformStateInfo;

    #[test]
    fn frame_roundtrip() {
        let msg = root(
            6,
            SzseBinaryBodyEnum::PlatformStateInfo(PlatformStateInfo {
                platform_id: 1,
                platform_state: 2,
            }),
        );
        let mut buf = BytesMut::new();
        encode_frame(&msg, &mut buf);
        let (back, n) = decode_frame(&mut buf.clone()).unwrap();
        assert_eq!(n, buf.len());
        assert_eq!(back.msg_type, 6);
        match &back.body {
            SzseBinaryBodyEnum::PlatformStateInfo(p) => assert_eq!(p.platform_state, 2),
            other => panic!("{other:?}"),
        }
        // 校验和一致性（debug 断言路径已验证；显式再验一次编码端值）
        let cs = i32::from_be_bytes(buf[buf.len() - 4..].try_into().unwrap());
        assert_eq!(cs, szse_checksum(&buf[..buf.len() - 4]));
    }

    #[test]
    fn partial_frame_waits() {
        let msg = root(3, SzseBinaryBodyEnum::Heartbeat(Heartbeat {}));
        let mut buf = BytesMut::new();
        msg.encode(&mut buf);
        for cut in 1..buf.len() {
            let mut part = BytesMut::from(&buf[..cut]);
            if let Some(total) = frame_len(&part) {
                assert!(total > part.len());
            }
            if cut < buf.len() {
                assert!(decode_frame(&mut part).is_none());
            }
        }
    }
}

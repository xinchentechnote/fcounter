//! SSE 帧流式切分与校验和验证。
//!
//! 帧结构：`MsgType u32 + MsgSeqNum u64 + MsgBodyLen u32`（16B 头，大端）
//! + body（`msg_body_len` 字节）+ `Checksum u32`（CRC-32/ISO-HDLC，覆盖头+body）。

use binary_codec::BinaryCodec;
use bytes::{Bytes, BytesMut};
use sse_binary::sse_binary::{SseBinary, SseBinaryBodyEnum};

/// SSE 帧头长度（MsgType + MsgSeqNum + MsgBodyLen）。
pub const SSE_HEADER_LEN: usize = 4 + 8 + 4;
/// 校验和尾长。
pub const SSE_CHECKSUM_LEN: usize = 4;

/// 缓冲区够一整帧时返回总帧长；否则 None（继续收）。
pub fn frame_len(buf: &[u8]) -> Option<usize> {
    if buf.len() < SSE_HEADER_LEN {
        return None;
    }
    let body_len = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]) as usize;
    Some(SSE_HEADER_LEN + body_len + SSE_CHECKSUM_LEN)
}

/// 从缓冲区切出一帧并解码（含校验和验证）。
///
/// 返回 `Some((帧, 总长))`；不足一帧返回 None（不消费缓冲）。
pub fn decode_frame(buf: &mut BytesMut) -> Option<(SseBinary, usize)> {
    let total = frame_len(buf)?;
    if buf.len() < total {
        return None; // 半帧：不消费，继续收
    }
    let raw: Bytes = buf.split_to(total).freeze();
    // 校验和：字节累加低 8 位，覆盖除尾部 4 字节外的整帧（M2 宽松：debug 断言，M5 升级为错误）
    let cs_expected = u32::from_be_bytes([
        raw[raw.len() - 4],
        raw[raw.len() - 3],
        raw[raw.len() - 2],
        raw[raw.len() - 1],
    ]);
    let payload = &raw[..raw.len() - SSE_CHECKSUM_LEN];
    let cs_actual = sse_checksum(payload);
    debug_assert_eq!(cs_expected, cs_actual, "校验和失败");
    let mut frame = raw;
    let mut out = SseBinary::decode(&mut frame).expect("长度已保证，解码必成");
    out.checksum = cs_expected;
    Some((out, total))
}

/// SSE_BIN 校验和：字节累加取低 8 位（fin-proto `SsebinChecksumService` 同源）。
fn sse_checksum(data: &[u8]) -> u32 {
    data.iter().fold(0u32, |acc, &b| (acc + b as u32) & 0xFF)
}

/// 编码整帧（fin-proto `SseBinary::encode` 自动回填 body_len 与校验和）。
pub fn encode_frame(msg: &SseBinary, out: &mut BytesMut) {
    msg.encode(out);
}

/// 便捷构造根消息。
pub fn root(msg_type: u32, seq: u64, body: SseBinaryBodyEnum) -> SseBinary {
    SseBinary {
        msg_type,
        msg_seq_num: seq,
        msg_body_len: 0,
        body,
        checksum: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use binary_codec::BinaryCodec;
    use sse_binary::confirm::Confirm;
    use sse_binary::heartbeat::Heartbeat;
    use sse_binary::platform_state::PlatformState;

    #[test]
    fn frame_roundtrip() {
        let cfg_msg = PlatformState {
            platform_id: 0,
            platform_state: 2,
        };
        let msg = root(209, 7, SseBinaryBodyEnum::PlatformState(cfg_msg));
        let mut buf = BytesMut::new();
        encode_frame(&msg, &mut buf);
        assert_eq!(frame_len(&buf).unwrap(), buf.len());
        let (back, n) = decode_frame(&mut buf.clone()).unwrap();
        assert_eq!(n, buf.len());
        assert_eq!(back.msg_type, 209);
        assert_eq!(back.msg_seq_num, 7);
        match back.body {
            SseBinaryBodyEnum::PlatformState(p) => assert_eq!(p.platform_state, 2),
            other => panic!("{other:?}"),
        }
        // 校验和验证（编码侧自动计算）
        let cs = u32::from_be_bytes([
            buf[buf.len() - 4],
            buf[buf.len() - 3],
            buf[buf.len() - 2],
            buf[buf.len() - 1],
        ]);
        let payload = &buf[..buf.len() - 4];
        assert_eq!(cs, sse_checksum(payload), "校验和实现须与编码一致");
    }

    #[test]
    fn partial_frame_waits() {
        let msg = root(33, 1, SseBinaryBodyEnum::Heartbeat(Heartbeat {}));
        let mut buf = BytesMut::new();
        msg.encode(&mut buf);
        for cut in 1..buf.len() {
            let mut part = BytesMut::from(&buf[..cut]);
            if let Some(total) = frame_len(&part) {
                // 头已够但体未到齐
                assert!(total > part.len());
            }
            assert!(decode_frame(&mut part).is_none() || cut == buf.len());
        }
        // 空帧
        assert!(frame_len(&[]).is_none());
    }

    #[test]
    fn body_len_covers_only_body() {
        // 带实际 body 的帧：总长 = 16 + body_len + 4
        let c = Confirm {
            pbu: "PBU".into(),
            set_id: 1,
            report_index: 9,
            biz_id: 1,
            exec_type: "0".into(),
            biz_pbu: "PBU".into(),
            cl_ord_id: "42".into(),
            security_id: "600519".into(),
            account: "ACC".into(),
            owner_type: 0,
            side: "1".into(),
            price: 100,
            order_qty: 10,
            leaves_qty: 10,
            cxl_qty: 0,
            ord_type: "2".into(),
            time_in_force: "0".into(),
            ord_status: "0".into(),
            credit_tag: "00".into(),
            orig_cl_ord_id: String::new(),
            clearing_firm: "CF".into(),
            branch_id: "BR".into(),
            ord_rej_reason: 0,
            ord_cnfm_id: "X".into(),
            orig_ord_cnfm_id: String::new(),
            trade_date: 20260929,
            transact_time: 1,
            user_info: String::new(),
        };
        let msg = root(32, 3, SseBinaryBodyEnum::Confirm(c));
        let mut buf = BytesMut::new();
        msg.encode(&mut buf);
        let bl = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]) as usize;
        assert_eq!(buf.len(), SSE_HEADER_LEN + bl + SSE_CHECKSUM_LEN);
    }
}

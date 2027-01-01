use hbb_common::{bail, bytes::Bytes, get_version_number, ResultType};

// 端口转发多路复用帧格式（客户端/被控端都支持时启用）：
//   type: u8 | channel_id: u32 (大端) | payload_len: u32 (大端) | payload
// 每条帧作为一个加密帧通过 Stream::send_raw 发送，保留消息边界。
pub const FRAME_OPEN: u8 = 1;
pub const FRAME_DATA: u8 = 2;
pub const FRAME_CLOSE: u8 = 3;
pub const FRAME_ERROR: u8 = 4;

pub const FRAME_HEADER_LEN: usize = 9;
pub const MAX_PAYLOAD: usize = 1024 * 1024;
pub const MAX_CHANNELS: usize = 64;

/// 通道任务收到的控制指令。
#[derive(Debug)]
pub enum ChannelCommand {
    Data(Vec<u8>),
    Close,
    Error(String),
}

/// 双端都 >= 1.8.38 时，端口转发连接改为多路复用：
/// 一条已登录的通道由被控端按需打开多个目标连接，避免每个本地连接都重新登录。
pub fn is_support_port_forward_mux(version: &str) -> bool {
    get_version_number(version) >= get_version_number("1.8.38")
}

pub fn encode_frame(frame_type: u8, channel_id: u32, payload: &[u8]) -> ResultType<Vec<u8>> {
    if channel_id == 0 {
        bail!("invalid port forward channel id 0");
    }
    if payload.len() > MAX_PAYLOAD {
        bail!(
            "port forward payload too large: {} > {}",
            payload.len(),
            MAX_PAYLOAD
        );
    }
    let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    buf.push(frame_type);
    buf.extend_from_slice(&channel_id.to_be_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    Ok(buf)
}

pub fn decode_frame(data: &[u8]) -> ResultType<(u8, u32, Bytes)> {
    if data.len() < FRAME_HEADER_LEN {
        bail!("port forward frame too short: {}", data.len());
    }
    let frame_type = data[0];
    if !(FRAME_OPEN..=FRAME_ERROR).contains(&frame_type) {
        bail!("unknown port forward frame type: {}", frame_type);
    }
    let channel_id = u32::from_be_bytes([data[1], data[2], data[3], data[4]]);
    if channel_id == 0 {
        bail!("invalid port forward channel id 0");
    }
    let payload_len = u32::from_be_bytes([data[5], data[6], data[7], data[8]]) as usize;
    if payload_len > MAX_PAYLOAD {
        bail!("port forward payload too large: {}", payload_len);
    }
    if data.len() != FRAME_HEADER_LEN + payload_len {
        bail!(
            "port forward frame length mismatch: {} != {}",
            data.len(),
            FRAME_HEADER_LEN + payload_len
        );
    }
    let payload = Bytes::copy_from_slice(&data[FRAME_HEADER_LEN..]);
    Ok((frame_type, channel_id, payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip_preserves_type_channel_and_payload() {
        let payload = b"ssh banner";
        let frame = encode_frame(FRAME_DATA, 42, payload).unwrap();
        assert_eq!(frame.len(), FRAME_HEADER_LEN + payload.len());
        let (frame_type, channel_id, decoded) = decode_frame(&frame).unwrap();
        assert_eq!(frame_type, FRAME_DATA);
        assert_eq!(channel_id, 42);
        assert_eq!(decoded.as_ref(), payload);
    }

    #[test]
    fn empty_payload_frames_are_supported() {
        for frame_type in [FRAME_OPEN, FRAME_CLOSE] {
            let frame = encode_frame(frame_type, 1, &[]).unwrap();
            let (decoded_type, channel_id, payload) = decode_frame(&frame).unwrap();
            assert_eq!(decoded_type, frame_type);
            assert_eq!(channel_id, 1);
            assert!(payload.is_empty());
        }
    }

    #[test]
    fn encode_and_decode_reject_invalid_frames() {
        assert!(encode_frame(FRAME_DATA, 0, b"x").is_err());
        assert!(encode_frame(FRAME_DATA, 1, &vec![0u8; MAX_PAYLOAD + 1]).is_err());

        let valid = encode_frame(FRAME_DATA, 1, b"x").unwrap();
        assert!(decode_frame(&valid[..valid.len() - 1]).is_err());
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(decode_frame(&trailing).is_err());
        let mut bad_type = valid.clone();
        bad_type[0] = 99;
        assert!(decode_frame(&bad_type).is_err());
        let mut zero_channel = valid;
        zero_channel[1..5].copy_from_slice(&0u32.to_be_bytes());
        assert!(decode_frame(&zero_channel).is_err());
    }

    #[test]
    fn mux_is_enabled_starting_from_1_8_38() {
        assert!(!is_support_port_forward_mux("1.8.37"));
        assert!(!is_support_port_forward_mux("1.8.37-1"));
        assert!(is_support_port_forward_mux("1.8.38"));
        assert!(is_support_port_forward_mux("1.8.38-1"));
        assert!(is_support_port_forward_mux("1.9.0"));
    }
}

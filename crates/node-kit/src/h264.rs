//! Lightweight Annex-B H.264 NAL scanner for keyframe detection.

/// Returns `true` if the Annex-B H.264 access unit contains an IDR slice
/// (NAL unit type 5) or SPS (NAL unit type 7).
pub fn is_h264_keyframe(au: &[u8]) -> bool {
    let mut i = 0;
    while i + 3 < au.len() {
        let nal_pos = if au[i..].starts_with(&[0, 0, 0, 1]) {
            Some(i + 4)
        } else if au[i..].starts_with(&[0, 0, 1]) {
            Some(i + 3)
        } else {
            None
        };

        if let Some(pos) = nal_pos {
            if pos < au.len() {
                let nal_type = au[pos] & 0x1f;
                if nal_type == 5 || nal_type == 7 {
                    return true;
                }
            }
            i = pos;
        } else {
            i += 1;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_idr_and_sps_with_3_or_4_byte_start_codes() {
        // 4-byte start code + SPS (0x67 -> type 7)
        assert!(is_h264_keyframe(&[0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f]));
        // 3-byte start code + IDR (0x65 -> type 5)
        assert!(is_h264_keyframe(&[0, 0, 1, 0x65, 0x88, 0x84]));
        // Non-IDR P-frame (0x41 -> type 1)
        assert!(!is_h264_keyframe(&[0, 0, 0, 1, 0x41, 0x9a, 0x01]));
        // Empty / truncated
        assert!(!is_h264_keyframe(&[]));
        assert!(!is_h264_keyframe(&[0, 0, 0, 1]));
    }
}

//! `application/vnd.amazon.eventstream` frames for the
//! `InvokeEndpointWithResponseStream` output (`ResponseStream`: `PayloadPart`,
//! `ModelStreamError`, `InternalStreamFailure`).

const HEADER_TYPE_STRING: u8 = 7;

/// One frame: prelude, headers, payload and the two CRCs.
pub(crate) fn encode_frame(headers: &[(&str, &str)], payload: &[u8]) -> Vec<u8> {
    let mut hdr = Vec::new();
    for (name, value) in headers {
        hdr.push(name.len() as u8);
        hdr.extend_from_slice(name.as_bytes());
        hdr.push(HEADER_TYPE_STRING);
        hdr.extend_from_slice(&(value.len() as u16).to_be_bytes());
        hdr.extend_from_slice(value.as_bytes());
    }
    let total = 12 + hdr.len() + payload.len() + 4;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&(hdr.len() as u32).to_be_bytes());
    let prelude_crc = crc32fast::hash(&out[..8]);
    out.extend_from_slice(&prelude_crc.to_be_bytes());
    out.extend_from_slice(&hdr);
    out.extend_from_slice(payload);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

/// A `PayloadPart` event: the raw bytes are the event payload (`Bytes` is the
/// `@eventPayload` member).
pub(crate) fn payload_part(bytes: &[u8]) -> Vec<u8> {
    encode_frame(
        &[
            (":event-type", "PayloadPart"),
            (":content-type", "application/octet-stream"),
            (":message-type", "event"),
        ],
        bytes,
    )
}

fn exception(kind: &str, body: serde_json::Value) -> Vec<u8> {
    encode_frame(
        &[
            (":exception-type", kind),
            (":content-type", "application/json"),
            (":message-type", "exception"),
        ],
        body.to_string().as_bytes(),
    )
}

/// An in-stream `ModelStreamError`.
pub(crate) fn model_stream_error(message: &str, error_code: &str) -> Vec<u8> {
    exception(
        "ModelStreamError",
        serde_json::json!({ "Message": message, "ErrorCode": error_code }),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Decode one frame: its string headers and payload, checking both CRCs.
    pub(crate) fn decode(buf: &[u8]) -> (Vec<(String, String)>, Vec<u8>, usize) {
        let total = u32::from_be_bytes(buf[0..4].try_into().unwrap()) as usize;
        let hlen = u32::from_be_bytes(buf[4..8].try_into().unwrap()) as usize;
        assert_eq!(
            u32::from_be_bytes(buf[8..12].try_into().unwrap()),
            crc32fast::hash(&buf[..8])
        );
        assert_eq!(
            u32::from_be_bytes(buf[total - 4..total].try_into().unwrap()),
            crc32fast::hash(&buf[..total - 4])
        );
        let mut headers = Vec::new();
        let mut i = 12;
        while i < 12 + hlen {
            let n = buf[i] as usize;
            let name = String::from_utf8(buf[i + 1..i + 1 + n].to_vec()).unwrap();
            i += 1 + n;
            assert_eq!(buf[i], HEADER_TYPE_STRING);
            let vl = u16::from_be_bytes(buf[i + 1..i + 3].try_into().unwrap()) as usize;
            let value = String::from_utf8(buf[i + 3..i + 3 + vl].to_vec()).unwrap();
            i += 3 + vl;
            headers.push((name, value));
        }
        (headers, buf[12 + hlen..total - 4].to_vec(), total)
    }

    #[test]
    fn a_payload_part_carries_the_raw_bytes() {
        let f = payload_part(b"\x00\xffabc");
        let (h, p, total) = decode(&f);
        assert_eq!(total, f.len());
        assert!(h.contains(&(":event-type".into(), "PayloadPart".into())));
        assert!(h.contains(&(":message-type".into(), "event".into())));
        assert_eq!(p, b"\x00\xffabc");
    }

    #[test]
    fn a_model_stream_error_is_an_exception_frame() {
        let f = model_stream_error("boom", "500");
        let (h, p, _) = decode(&f);
        assert!(h.contains(&(":exception-type".into(), "ModelStreamError".into())));
        assert!(h.contains(&(":message-type".into(), "exception".into())));
        let v: serde_json::Value = serde_json::from_slice(&p).unwrap();
        assert_eq!(v["Message"], "boom");
        assert_eq!(v["ErrorCode"], "500");
    }
}

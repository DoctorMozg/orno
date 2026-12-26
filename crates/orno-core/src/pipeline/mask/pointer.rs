//! JSON Pointer and URI fragment encoding helpers for schema reference masking.

pub(super) fn pointer_child(parent: &str, key: &str) -> String {
    let mut path = parent.to_owned();
    push_pointer_token(&mut path, key);
    path
}

pub(super) fn push_pointer_token(path: &mut String, key: &str) {
    path.push('/');
    path.push_str(&key.replace('~', "~0").replace('/', "~1"));
}

pub(super) fn valid_pointer(pointer: &str) -> bool {
    pointer
        .split('~')
        .skip(1)
        .all(|part| part.starts_with(['0', '1']))
}

pub(super) fn split_reference(reference: &str) -> Option<(&str, String)> {
    let (resource, fragment) = reference.split_once('#').unwrap_or((reference, ""));
    Some((resource, decode_fragment(fragment)?))
}

pub(super) fn decode_fragment(fragment: &str) -> Option<String> {
    let mut bytes = fragment.as_bytes().iter().copied();
    let mut decoded = Vec::with_capacity(fragment.len());
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let hi = char::from(bytes.next()?).to_digit(16)?;
            let lo = char::from(bytes.next()?).to_digit(16)?;
            u8::try_from(hi * 16 + lo).ok()?
        } else {
            byte
        });
    }
    String::from_utf8(decoded).ok()
}

pub(super) fn encode_pointer_fragment(pointer: &str) -> String {
    use std::fmt::Write as _;
    let mut fragment = String::from("#");
    for byte in pointer.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(&byte) {
            fragment.push(char::from(byte));
        } else {
            write!(fragment, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    fragment
}

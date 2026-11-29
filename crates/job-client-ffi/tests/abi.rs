//! The exports as a host calls them: a length past the bound is refused before a byte is read.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use job_client_ffi::{jc_abi_version, jc_decode_cursor, jc_state_for_cursor, jc_step};

#[test]
fn an_input_past_the_bound_is_refused_not_read() {
    // A length no buffer holds, over a pointer that points at one byte: were it read, this would fault.
    let one = [0u8; 1];
    let mut out = [0u8; 16];
    let n = jc_state_for_cursor(one.as_ptr(), 0x1_0001, out.as_mut_ptr(), out.len());
    assert_eq!(n, -1, "BAD_INPUT");
    assert_eq!(
        jc_step(one.as_ptr(), usize::MAX, out.as_mut_ptr(), out.len()),
        -1
    );
}

#[test]
fn a_long_cursor_within_the_bound_is_a_bad_cursor_not_a_crash() {
    let mut input = vec![0u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    input.extend(std::iter::repeat_n(b'a', 60_000));
    let mut out = [0u8; 128];
    assert_eq!(
        jc_state_for_cursor(input.as_ptr(), input.len(), out.as_mut_ptr(), out.len()),
        -3
    );
}

#[test]
fn the_abi_version_is_the_one_the_codecs_speak() {
    assert_eq!(jc_abi_version(), 8);
}

#[test]
fn a_cursor_is_read_by_the_kernel_and_a_malformed_one_is_refused() {
    let c = job_client::Cursor::from_parts("sc", "id1", "00ff", 4096).unwrap();
    let text = job_client::encode(&c);
    let mut out = [0u8; 256];
    let n = jc_decode_cursor(text.as_ptr(), text.len(), out.as_mut_ptr(), out.len());
    let mut want = vec![2];
    want.extend_from_slice(b"sc");
    want.push(3);
    want.extend_from_slice(b"id1");
    want.push(4);
    want.extend_from_slice(b"00ff");
    want.extend_from_slice(&4096u64.to_le_bytes());
    assert_eq!(&out[..usize::try_from(n).unwrap()], &want[..]);
    let bad = format!("{text}0");
    assert_eq!(
        jc_decode_cursor(bad.as_ptr(), bad.len(), out.as_mut_ptr(), out.len()),
        -3
    );
}

//! The exports as a host calls them: a length past the bound is refused before a byte is read.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use job_client_ffi::{
    jc_abi_version, jc_authority, jc_decode_cursor, jc_state_for_cursor, jc_step, jc_write_state,
    jc_write_step,
};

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
    assert_eq!(jc_abi_version(), 10);
}

#[test]
fn a_state_with_no_fence_is_read_back_whole() {
    // `[at = Some(0), len = 1, take = false, fence = None]`, then `[state, now, draw, Go]`.
    let mut input = vec![1u8];
    input.extend_from_slice(&0u64.to_le_bytes());
    input.extend_from_slice(&1u64.to_le_bytes());
    input.extend_from_slice(&[0, 0]);
    let mut state = [0u8; 64];
    let n = jc_write_state(input.as_ptr(), input.len(), state.as_mut_ptr(), state.len());
    let mut input = state[..usize::try_from(n).unwrap()].to_vec();
    input.extend_from_slice(&[0; 13]);
    let mut out = [0u8; 128];
    let n = jc_write_step(input.as_ptr(), input.len(), out.as_mut_ptr(), out.len());
    // The next state, one action, and it is a send.
    assert!(n > 0, "refused: {n}");
    assert_eq!(out[40..42], [1, 0]);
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

/// `[status u16, code flag, code u64?, message, code_text, sandbox_id, ours]`, each of the four a u16 length and bytes.
fn authority_input(status: u16, code: Option<u64>, said: [&str; 4]) -> Vec<u8> {
    let mut v = status.to_le_bytes().to_vec();
    match code {
        Some(c) => {
            v.push(1);
            v.extend_from_slice(&c.to_le_bytes());
        }
        None => v.push(0),
    }
    for f in said {
        v.extend_from_slice(&u16::try_from(f.len()).unwrap().to_le_bytes());
        v.extend_from_slice(f.as_bytes());
    }
    v
}

fn authority_of(input: &[u8]) -> i32 {
    let mut out = [0u8; 4];
    let n = jc_authority(input.as_ptr(), input.len(), out.as_mut_ptr(), out.len());
    if n == 1 { i32::from(out[0]) } else { n }
}

#[test]
fn the_kernel_reads_a_refusals_fields_and_the_host_only_parses() {
    let gone = "The sandbox was not found";
    // E2B's answer for a sandbox it no longer has, naming ours: the sandbox is gone (1).
    assert_eq!(
        authority_of(&authority_input(502, Some(502), [gone, "", "abc", "abc"])),
        1
    );
    // The same answer naming another sandbox, or a proxy's bare 502: not the backend's word (0).
    assert_eq!(
        authority_of(&authority_input(502, Some(502), [gone, "", "xyz", "abc"])),
        0
    );
    assert_eq!(
        authority_of(&authority_input(502, None, ["", "", "", "abc"])),
        0
    );
    // Beyond's front for an ended session (2).
    assert_eq!(
        authority_of(&authority_input(
            401,
            None,
            ["session ended", "session_ended", "", ""]
        )),
        2
    );
    // A field cut short is bad input.
    let cut = authority_input(502, Some(502), [gone, "", "abc", "abc"]);
    assert_eq!(authority_of(&cut[..cut.len() - 1]), -1);
}

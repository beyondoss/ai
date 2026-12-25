//! Where the linker puts execd's code, which decides what of it is in memory: what a start runs goes first
//! (`start.ld`), what only a rare request runs goes last (`cold.ld`).

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=cold.ld");
    println!("cargo:rerun-if-changed=start.ld");
    let var = |name| std::env::var(name).unwrap_or_default();
    // A linker script: the GNU linkers and lld take it. Apple's and Microsoft's do not, and mold fails the build
    // on it, so it is left out where a flag or the linker's own name says mold (not under `mold -run`).
    let mold =
        var("CARGO_ENCODED_RUSTFLAGS").contains("mold") || var("RUSTC_LINKER").contains("mold");
    if var("CARGO_CFG_TARGET_OS") == "linux" && !mold {
        for script in ["start.ld", "cold.ld"] {
            println!(
                "cargo:rustc-link-arg-bins=-Wl,-T,{}/{script}",
                var("CARGO_MANIFEST_DIR")
            );
        }
    }
}

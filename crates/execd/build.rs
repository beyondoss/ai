//! Links the code no sandbox runs until somebody asks for it apart from the code every sandbox runs (`cold.ld`).

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=cold.ld");
    let var = |name| std::env::var(name).unwrap_or_default();
    // A linker script: the GNU linkers and lld take it. Apple's and Microsoft's do not, and mold fails the build
    // on it, so it is left out where a flag or the linker's own name says mold (not under `mold -run`).
    let mold =
        var("CARGO_ENCODED_RUSTFLAGS").contains("mold") || var("RUSTC_LINKER").contains("mold");
    if var("CARGO_CFG_TARGET_OS") == "linux" && !mold {
        println!(
            "cargo:rustc-link-arg-bins=-Wl,-T,{}/cold.ld",
            var("CARGO_MANIFEST_DIR")
        );
    }
}

fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rerun-if-changed=src/vault.m");
        cc::Build::new()
            .file("src/vault.m")
            .flag("-fobjc-arc")
            .compile("penguin_vault");
        println!("cargo:rustc-link-lib=framework=Security");
        println!("cargo:rustc-link-lib=framework=Foundation");
    }
    tauri_build::build()
}

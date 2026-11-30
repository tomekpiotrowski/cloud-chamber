fn main() {
    println!(
        "cargo:rustc-link-arg-bin=drive-mount=-Wl,-rpath,$ORIGIN/../../.local/lib/drive-mount"
    );
}

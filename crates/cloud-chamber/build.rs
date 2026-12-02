fn main() {
    println!(
        "cargo:rustc-link-arg-bin=cloud-chamber=-Wl,-rpath,$ORIGIN/../../.local/lib/cloud-chamber"
    );
}

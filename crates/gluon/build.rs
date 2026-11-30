fn main() {
    println!("cargo:rustc-link-arg-bin=gluon=-Wl,-rpath,$ORIGIN/../../.local/lib/gluon");
}

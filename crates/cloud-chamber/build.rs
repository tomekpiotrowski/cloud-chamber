fn main() {
    println!("cargo:rustc-link-arg-bin=cloud-chamber=-Wl,-rpath,$ORIGIN/../lib/cloud-chamber");
}

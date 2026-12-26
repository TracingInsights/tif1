//! Copies `native/src/telfile.rs` without its `//!` lines, so that `lib.rs` can `include!` the shipped
//! source and call its private functions.
use std::{env, fs, path::Path};

fn main() {
    let source = "../../../../../native/src/telfile.rs";
    println!("cargo:rerun-if-changed={source}");
    let text = fs::read_to_string(source).expect("telfile.rs");
    let kept: Vec<&str> = text.lines().filter(|line| !line.starts_with("//!")).collect();
    let out = Path::new(&env::var("OUT_DIR").expect("OUT_DIR")).join("telfile.rs");
    fs::write(out, kept.join("\n")).expect("write");
}

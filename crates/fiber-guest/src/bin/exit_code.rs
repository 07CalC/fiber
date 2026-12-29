//! A WASI command that exits with status 3.

use std::process::exit;

fn main() {
    exit(3);
}

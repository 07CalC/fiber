fn main() -> Result<(), String> {
    let path = std::env::args()
        .nth(0)
        .expect("Please provide a file path as an argument.");

    match std::fs::read_to_string(&path) {
        Ok(contents) => {
            println!("{}", contents);
            Ok(())
        }
        Err(e) => Err(format!("Failed to read file '{}': {}", path, e)),
    }
}

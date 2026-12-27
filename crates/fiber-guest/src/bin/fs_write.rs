fn main() -> Result<(), String> {
    let path = std::env::args()
        .nth(0)
        .expect("Please provide a file path as an argument.");

    let content = std::env::args()
        .nth(1)
        .expect("Please provide content to write to the file as an argument.");

    match std::fs::write(&path, content) {
        Ok(_) => {
            println!("Successfully wrote to file '{}'", path);
            Ok(())
        }
        Err(e) => Err(format!("Failed to write to file '{}': {}", path, e)),
    }
}

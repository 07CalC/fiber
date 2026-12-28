fn main() -> Result<(), String> {
    let mut args = std::env::args();
    let path = args
        .next()
        .expect("Please provide a file path as an argument.");

    let content = args
        .next()
        .expect("Please provide content to write to the file as an argument.");

    match std::fs::write(&path, content) {
        Ok(_) => {
            println!("Successfully wrote to file '{}'", path);
            Ok(())
        }
        Err(e) => Err(format!("Failed to write to file '{}': {}", path, e)),
    }
}

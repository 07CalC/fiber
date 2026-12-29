//! A WASI command that writes supplied text to a mounted file.

fn main() -> Result<(), String> {
    let mut args = std::env::args();
    let path = args
        .next()
        .ok_or("Please provide a file path as an argument.")?;

    let content = args
        .next()
        .ok_or("Please provide content to write to the file as an argument.")?;

    match std::fs::write(&path, content) {
        Ok(_) => {
            println!("Successfully wrote to file '{}'", path);
            Ok(())
        }
        Err(e) => Err(format!("Failed to write to file '{}': {}", path, e)),
    }
}

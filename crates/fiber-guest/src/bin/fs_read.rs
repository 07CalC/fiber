//! A WASI command that reads a mounted file and optionally checks its contents.

fn main() -> Result<(), String> {
    let mut args = std::env::args();
    let path = args
        .next()
        .ok_or("Please provide a file path as an argument.")?;
    let expected = args.next();

    match std::fs::read_to_string(&path) {
        Ok(contents) if expected.is_some_and(|expected| contents != expected) => {
            Err(format!("Unexpected contents in '{path}'"))
        }
        Ok(contents) => {
            println!("{}", contents);
            Ok(())
        }
        Err(e) => Err(format!("Failed to read file '{}': {}", path, e)),
    }
}

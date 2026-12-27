use std::fs;

fn main() {
    for path in ["/input/data.txt", "/etc/passwd", "/input/../../etc/passwd"] {
        match fs::read_to_string(path) {
            Ok(data) => println!("{path}: {data}"),
            Err(err) => println!("{path}: {err}"),
        }
    }

    match fs::write("/output/result.txt", "Hello from WASM") {
        Ok(_) => println!("Write successful"),
        Err(err) => println!("Write failed: {err}"),
    }
}

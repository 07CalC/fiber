use std::env;

fn main() {
    println!("Arguments:");

    for arg in env::args() {
        println!("  {arg}");
    }

    println!("Environment:");

    for (key, value) in env::vars() {
        println!("  {key}={value}");
    }
}

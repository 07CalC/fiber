fn main() {
    println!("This program will sleep for 1 seconds...");
    std::thread::sleep(std::time::Duration::from_millis(1000));
    println!("Done sleeping!");
}

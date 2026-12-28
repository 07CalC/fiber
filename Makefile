CLI = fiber-cli
GUESTS = fiber-guest
WASM_TARGET = wasm32-wasip2

cli: 
	cargo run -p $(CLI)

guests: 
	cargo build -p $(GUESTS) --target $(WASM_TARGET) --release --bins --lib --example sqlite_workflow

test: guests
	cargo test

CLI = fiber-cli
GUESTS = fiber-guest
WASM_TARGET = wasm32-wasip2

.PHONY: cli guests test install-cli install-host install-control

cli:
	cargo build --locked -p $(CLI)

guests: 
	cargo build -p $(GUESTS) --target $(WASM_TARGET) --release --bins --lib --examples

test: guests
	cargo test

install-cli:
	cargo install --path crates/$(CLI) --locked

install-host: install-cli
	cargo install --path crates/fiberd --locked

install-control: install-cli
	cargo install --path crates/fiber-control --locked

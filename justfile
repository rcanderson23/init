name := "init"
socket_path := "/tmp/init.sock"

default:
  @just --list

fmt:
  cargo +nightly fmt

lint:
  cargo clippy

build:
  cargo build --release

server:
  cargo run --release --bin init -- --socket-path "{{socket_path}}"

[positional-arguments]
ctl *args:
  cargo run --release --bin initctl -- --socket-path "{{socket_path}}" "$@"

test:
  cargo test

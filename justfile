name := "reaper"

default:
  @just --list

fmt:
  cargo +nightly fmt

lint:
  cargo clippy

build:
  cargo build --release

test:
  cargo test

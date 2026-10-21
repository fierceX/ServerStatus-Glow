.PHONY: build test check fmt clippy web web-build clean run smoke openapi cross

build:
	cargo build --release

test:
	cargo test --workspace

check:
	cargo check --workspace

fmt:
	cargo fmt

fmt-check:
	cargo fmt --check

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

web-install:
	cd web && pnpm install

web-build:
	cd web && pnpm install && pnpm build

web-lint:
	cd web && pnpm lint && pnpm typecheck

run:
	cargo run -p glow-server

smoke:
	cargo build --workspace
	./scripts/smoke.sh

openapi:
	./scripts/gen-openapi.sh

cross:
	./scripts/build-targets.sh

clean:
	cargo clean

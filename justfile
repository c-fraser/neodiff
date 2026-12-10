version := `grep -m1 '^version' Cargo.toml | cut -d '"' -f2`

# print the version of the project
version:
    @echo '{{ version }}'

# remove build related files
clean:
    cargo clean
    rm -rf ./dist ./result

# upgrade the project dependencies and the nix inputs
upgrade:
    cargo update
    nix flake update

# format the project source files
format:
    addlicense -c 'c-fraser' -l apache -y '2025' ./src
    cargo fmt --all

# check the formatting and run clippy on the source files
lint:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings

# run the unit and integration tests (requires docker)
test:
    cargo test --workspace

# build the release binary
build: lint test
    cargo build --release

# serve the docs site on http://localhost:3000
docs:
    npx --yes docsify-cli serve .

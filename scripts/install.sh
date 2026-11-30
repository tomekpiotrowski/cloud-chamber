#!/usr/bin/env bash
set -euo pipefail

project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_dir"
scripts/build-sdk.sh
GOFLAGS="${GOFLAGS:+$GOFLAGS }-buildvcs=false" cargo build --locked --release -p gluon

install -Dm755 target/release/gluon "$HOME/.cargo/bin/gluon"
lib_dir="$HOME/.local/lib/gluon"
for library in libproton_drive_sdk.so libproton_crypto.so libe_sqlite3.so; do
    install -Dm755 "vendor/lib/$library" "$lib_dir/$library"
done
config_dir=${XDG_CONFIG_HOME:-"$HOME/.config"}
install -Dm644 systemd/gluon.service "$config_dir/systemd/user/gluon.service"
systemctl --user daemon-reload
systemctl --user enable gluon.service

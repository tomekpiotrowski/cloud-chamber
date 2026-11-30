#!/usr/bin/env bash
set -euo pipefail

project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_dir"
scripts/build-sdk.sh
GOFLAGS="${GOFLAGS:+$GOFLAGS }-buildvcs=false" cargo build --locked --release -p drive-mount

install -Dm755 target/release/drive-mount "$HOME/.cargo/bin/drive-mount"
lib_dir="$HOME/.local/lib/drive-mount"
for library in libproton_drive_sdk.so libproton_crypto.so libe_sqlite3.so; do
    install -Dm755 "vendor/lib/$library" "$lib_dir/$library"
done
config_dir=${XDG_CONFIG_HOME:-"$HOME/.config"}
install -Dm644 systemd/drive-mount.service "$config_dir/systemd/user/drive-mount.service"
systemctl --user daemon-reload
systemctl --user enable drive-mount.service

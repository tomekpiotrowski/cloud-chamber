#!/usr/bin/env bash
set -euo pipefail

# Install cloud-chamber, its libraries and its user service for the current user.
#
# The same script ships inside the release download, so it works from either
# an unpacked download, which already holds the built program and libraries,
# or a source checkout, where it builds them first.
#
# The program finds its libraries through a run path relative to
# ~/.local/bin, so the install locations below must stay together.
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ -x "$here/bin/cloud-chamber" ]]; then
    program="$here/bin/cloud-chamber"
    library_dir="$here/lib"
    service="$here/systemd/cloud-chamber.service"
else
    project_dir=$(cd "$here/.." && pwd)
    cd "$project_dir"
    scripts/build-sdk.sh
    GOFLAGS="${GOFLAGS:+$GOFLAGS }-buildvcs=false" cargo build --locked --release -p cloud-chamber
    program="$project_dir/target/release/cloud-chamber"
    library_dir="$project_dir/vendor/lib"
    service="$project_dir/systemd/cloud-chamber.service"
fi

bin_dir="$HOME/.local/bin"
install -Dm755 "$program" "$bin_dir/cloud-chamber"
lib_dir="$HOME/.local/lib/cloud-chamber"
for library in libproton_drive_sdk.so libproton_crypto.so libe_sqlite3.so; do
    install -Dm755 "$library_dir/$library" "$lib_dir/$library"
done
config_dir=${XDG_CONFIG_HOME:-"$HOME/.config"}
install -Dm644 "$service" "$config_dir/systemd/user/cloud-chamber.service"
systemctl --user daemon-reload
systemctl --user enable cloud-chamber.service

case ":$PATH:" in
    *":$bin_dir:"*) ;;
    *) echo "Add $bin_dir to PATH to run cloud-chamber by name." >&2 ;;
esac

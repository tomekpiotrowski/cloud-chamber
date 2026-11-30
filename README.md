# drive-mount

Mount Proton Drive's My Files as a read-only folder on Linux. Open a file to download and verify that revision. The next open can reuse the local copy. Folder updates arrive through Proton's change feed. Proton Docs and Sheets do not appear, because Drive holds no file to download for them. Entries which Proton's library cannot read, such as unfinished uploads, are left out too.

This is a personal, third-party application which Proton does not support. It follows [Proton's guidelines for personal projects](https://github.com/ProtonDriveApps/sdk/blob/39933bb1ab7e4d08321c2ce43317c09ee5bac7d4/README.md#usage-guidelines-for-personal-projects).

## Install

The build needs Rust, the .NET 10 SDK, Go, a C compiler, Clang, Git and the Protocol Buffers compiler. The mount uses FUSE 3 and a desktop keyring that provides Secret Service. `notify-send` displays service failures.

On Arch Linux, the build and runtime packages are available through Pacman. With Rust installed, run the following.

```sh
sudo pacman -S --needed dotnet-sdk go gcc clang git protobuf fuse3 gnome-keyring libnotify
./scripts/install.sh
drive-mount login
systemctl --user start drive-mount.service
```

The installer builds Proton's pinned Drive and cryptography libraries from source. It installs the program in `~/.cargo/bin`, its libraries in `~/.local/lib/drive-mount` and the user service in `~/.config/systemd/user` (or under `$XDG_CONFIG_HOME`). It enables the service for subsequent logins. The desktop keyring must be unlocked for the service to read its session.

## Use

- Run `drive-mount status` for the saved-session state, download cache size and mount status of `~/ProtonDrive`.
- Run `drive-mount ls /` to check sign-in and list My Files from the terminal. Stop the service first if it is running.
- Run `drive-mount mount ~/ProtonDrive --cache-size 5G` to mount in a terminal. Press Ctrl+C to stop it. Stop the service before running this command.
- Run `journalctl --user -u drive-mount` to read the service log.
- Run `systemctl --user stop drive-mount.service` and then `drive-mount logout` to remove the saved session and the cache.

The mount downloads each file fully before the first read. The download cache defaults to 5 GiB, with room for any currently open files. Downloaded contents are stored as regular files under `$XDG_CACHE_HOME/drive-mount/files` (usually `~/.cache/drive-mount/files`) in a folder readable only by your user. The metadata cache is encrypted. The keyring stores the session and the derived key password needed to reopen the drive.

## Develop and test

```sh
./scripts/build-sdk.sh
GOFLAGS=-buildvcs=false cargo test --locked --workspace
GOFLAGS=-buildvcs=false cargo clippy --locked --workspace --all-targets -- -D warnings
```

The regular tests use fake account and Drive data. The filesystem test needs access to `/dev/fuse` and permission to mount a temporary folder.

For a live check, create a `drive-mount-test` folder in My Files and upload a few files with known contents. Generate a checksum file from your local copies with `sha256sum`, using simple names relative to the folder. Stop the service first so the live test can use the saved session by itself.

```sh
DRIVE_MOUNT_TEST_CHECKSUMS=/absolute/path/to/SHA256SUMS \
  GOFLAGS=-buildvcs=false cargo test --locked -p drive-mount --test live -- --ignored
```

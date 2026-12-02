# cloud-chamber

Mount Proton Drive's My Files as a folder on Linux. Open a file to download and verify that revision; the next open reuses the local copy. Creating, editing, renaming, moving and deleting files and folders all work in the mount. Folder updates made elsewhere arrive through Proton's change feed. Proton Docs and Sheets do not appear, because Drive holds no file to download for them. Entries which Proton's library cannot read, such as unfinished uploads, are left out too.

This is a personal, third-party application which Proton does not support. It follows [Proton's guidelines for personal projects](https://github.com/ProtonDriveApps/sdk/blob/39933bb1ab7e4d08321c2ce43317c09ee5bac7d4/README.md#usage-guidelines-for-personal-projects).

## Install

The mount uses FUSE 3, ICU and a desktop keyring that provides Secret Service. `notify-send` displays service and upload failures.

### From the release download

The download is built for x86-64 Linux with glibc 2.39 or newer. On Arch Linux, install the runtime packages, then download, check and install the latest release.

```sh
sudo pacman -S --needed fuse3 icu gnome-keyring libnotify
curl -LO https://github.com/tomekpiotrowski/cloud-chamber/releases/latest/download/cloud-chamber-x86_64-linux.tar.gz
curl -LO https://github.com/tomekpiotrowski/cloud-chamber/releases/latest/download/cloud-chamber-x86_64-linux.tar.gz.sha256
sha256sum -c cloud-chamber-x86_64-linux.tar.gz.sha256
tar -xzf cloud-chamber-x86_64-linux.tar.gz
cloud-chamber-x86_64-linux/install.sh
cloud-chamber login
systemctl --user start cloud-chamber.service
```

### From source

The build needs Rust, the .NET 10 SDK, Go, a C compiler, Clang, Git and the Protocol Buffers compiler. On Arch Linux, with Rust installed, run the following.

```sh
sudo pacman -S --needed dotnet-sdk go gcc clang git protobuf fuse3 icu gnome-keyring libnotify
./scripts/install.sh
cloud-chamber login
systemctl --user start cloud-chamber.service
```

Building from source compiles Proton's pinned Drive and cryptography libraries as well.

### Where it installs

Both ways install the program in `~/.local/bin`, its libraries in `~/.local/lib/cloud-chamber` and the user service in `~/.config/systemd/user` (or under `$XDG_CONFIG_HOME`), and enable the service for subsequent logins. If `~/.local/bin` is not on your `PATH`, the installer says so; add it in your shell configuration. The desktop keyring must be unlocked for the service to read its session.

## Use

- Run `cloud-chamber status` for the saved-session state, download cache size, pending uploads and mount status of `~/ProtonDrive`.
- Run `cloud-chamber ls /` to check sign-in and list My Files from the terminal. Stop the service first if it is running.
- Run `cloud-chamber mount ~/ProtonDrive --cache-size 5G` to mount in a terminal. Press Ctrl+C to stop it. Stop the service before running this command.
- Run `journalctl --user -u cloud-chamber` to read the service log.
- Run `systemctl --user stop cloud-chamber.service` and then `cloud-chamber logout` to remove the saved session and the cache. `cloud-chamber logout` refuses while uploads are still pending unless you pass `--discard-pending`.

### Reading, writing and offline behaviour

- **Downloads:** The mount downloads each file fully before the first read. The download cache defaults to 5 GiB, with room for any currently open files. Downloaded contents are stored as regular files under `$XDG_CACHE_HOME/cloud-chamber/files` (usually `~/.cache/cloud-chamber/files`) in a folder readable only by your user. The metadata cache is encrypted. The keyring stores the session and the derived key password needed to reopen the drive.
- **Uploads:** New and edited files appear in the mount right away and are saved in a persistent upload queue under `$XDG_STATE_HOME/cloud-chamber/uploads` (usually `~/.local/state/cloud-chamber/uploads`), separate from the download cache so they are never evicted or deleted by `cloud-chamber logout`. An upload starts 3 seconds after the last program closes the file, with up to 2 uploads at a time. Failed uploads retry with growing waits (from 5 seconds up to 10 minutes), survive restarts, and trigger a desktop notification after 5 consecutive failures.
- **Editor saves:** When an editor saves by writing a temporary file and renaming it over the original, cloud-chamber uploads the result as a new version of the original file, keeping its version history and sharing intact.
- **Conflict copies:** If a file changed on Proton Drive since cloud-chamber last saw it, or if a new file's name was taken in the meantime, cloud-chamber uploads your local version beside it as `name (conflict YYYY-MM-DD HH.MM).ext`. If the parent folder disappeared elsewhere, the conflict copy is uploaded to the top of My Files.
- **Deleting:** Removing files and folders (`rm`, `rmdir`) moves them to Proton Drive's trash so they can be recovered. Removing a file that has not been uploaded yet simply drops it from the queue.
- **Folder operations while offline:** Creating folders (`mkdir`), renaming and moving (`mv`), and deleting (`rm`, `rmdir`) contact Proton immediately and fail with an error when Proton cannot be reached. Only file contents are queued offline.
- **Permissions and links:** `chmod`, `chown` and `chgrp` are accepted and ignored so tools such as `cp -a` and `rsync -a` work. Symbolic links, hard links and extended attributes are not supported.

## Develop and test

```sh
./scripts/build-sdk.sh
GOFLAGS=-buildvcs=false cargo test --locked --workspace
GOFLAGS=-buildvcs=false cargo clippy --locked --workspace --all-targets -- -D warnings
```

The regular tests use fake account and Drive data. The filesystem test needs access to `/dev/fuse` and permission to mount a temporary folder.

For a live check, create a `cloud-chamber-test` folder in My Files and upload a few files with known contents. Generate a checksum file from your local copies with `sha256sum`, using simple names relative to the folder. Stop the service first so the live test can use the saved session by itself.

```sh
CLOUD_CHAMBER_TEST_CHECKSUMS=/absolute/path/to/SHA256SUMS \
  GOFLAGS=-buildvcs=false cargo test --locked -p cloud-chamber --test live -- --ignored
```

The Checks workflow runs formatting, lint and the tests on every push to `main` and on pull requests. To release, set the version in `Cargo.toml`, run `cargo update --workspace` so `Cargo.lock` records it, merge to `main` and push a matching tag such as `v0.1.0`; the Release workflow runs the checks, builds the x86-64 download and publishes it. A tag with a suffix, such as `v0.2.0-rc.1`, becomes a pre-release. Run the Release workflow by hand to try the packaging without publishing.

## License

MIT. See [LICENSE](LICENSE). The release download also contains Proton's libraries, which are MIT-licensed by Proton AG; see [proto/LICENSE.md](proto/LICENSE.md).

#!/usr/bin/env bash
set -euo pipefail

# Build Proton's C interface and its matching Rust-backed crypto library.
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
vendor_dir="$project_dir/vendor"
package_dir="$vendor_dir/packages"
sdk_commit=39933bb1ab7e4d08321c2ce43317c09ee5bac7d4
crypto_commit=fc2c10881e6fb44fc8a181c8db99cba73d06dfdb
crypto_version=0.40.1

case "$(uname -m)" in
    x86_64) platform=linux-x64 ;;
    aarch64) platform=linux-arm64 ;;
    *) echo 'The Proton library build requires x86-64 or ARM64 Linux.' >&2; exit 1 ;;
esac

checkout() {
    local url=$1 destination=$2 commit=$3
    if [[ ! -d "$destination/.git" ]]; then
        mkdir -p "$destination"
        git -C "$destination" init --quiet
        git -C "$destination" remote add origin "$url"
    fi
    if ! git -C "$destination" cat-file -e "$commit^{commit}" 2>/dev/null; then
        git -C "$destination" fetch --quiet --depth=1 origin "$commit"
    fi
    git -C "$destination" checkout --quiet --detach "$commit"
}

mkdir -p "$package_dir"
checkout https://github.com/ProtonDriveApps/sdk.git "$vendor_dir/sdk" "$sdk_commit"
checkout https://github.com/ProtonDriveApps/dotnet-crypto.git "$vendor_dir/dotnet-crypto" "$crypto_commit"

sdk_dir=$(cd "$vendor_dir/sdk" && pwd -P)
crypto_dir=$(cd "$vendor_dir/dotnet-crypto" && pwd -P)
cmp "$project_dir/proto/proton.drive.sdk.proto" "$sdk_dir/client/cs/src/protos/proton.drive.sdk.proto"

(
    cd "$crypto_dir/src/rust/proton-crypto-ffi"
    cargo build --release --target-dir "$vendor_dir/crypto-target"
)
native_dir="$crypto_dir/bin/runtimes/$platform/native"
install -Dm755 "$vendor_dir/crypto-target/release/libproton_crypto.so" "$native_dir/libproton_crypto.so"

cat > "$vendor_dir/nuget.config" <<'CONFIG'
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="proton-local" value="packages" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <clear />
    <packageSource key="proton-local">
      <package pattern="Proton.*" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
CONFIG

export DOTNET_CLI_HOME="$vendor_dir/dotnet-home"
export DOTNET_CLI_TELEMETRY_OPTOUT=1
export NUGET_PACKAGES="$vendor_dir/nuget-cache"
crypto_project="$crypto_dir/src/dotnet/Proton.Cryptography.csproj"
dotnet restore "$crypto_project" --configfile "$vendor_dir/nuget.config"
# Newer .NET SDKs than Proton's pin report CS8620 nullability warnings in the
# pinned crypto code, which its release build would otherwise treat as errors.
dotnet pack "$crypto_project" --no-restore -c Release "-p:Version=$crypto_version" \
    -p:WarningsNotAsErrors=CS8620 --output "$package_dir"

# NativeAOT loads SQLite and Proton's crypto at runtime. Resolve them
# relative to this library so the install works without LD_LIBRARY_PATH.
linker_targets="$vendor_dir/native-libraries.targets"
cat > "$linker_targets" <<'TARGETS'
<Project>
  <ItemGroup Condition="'$(MSBuildProjectName)' == 'Proton.Drive.Sdk.CExports'">
    <LinkerArg Include="-Wl,-rpath,'$ORIGIN'" />
  </ItemGroup>
</Project>
TARGETS

# NuGet's vulnerability audit (NU1903) flags the ILCompiler package that
# matches the installed .NET SDK. It is a build-time tool, so report the
# advisory as a warning instead of failing the build.
sdk_project="$sdk_dir/client/cs/src/Proton.Drive.Sdk.CExports/Proton.Drive.Sdk.CExports.csproj"
dotnet publish "$sdk_project" -c Release -r "$platform" -p:CryptoBackend=rust \
    -p:WarningsNotAsErrors=NU1903 \
    "-p:RestoreConfigFile=$vendor_dir/nuget.config" \
    "-p:CustomAfterMicrosoftCommonTargets=$linker_targets" --output "$vendor_dir/lib"
test -s "$vendor_dir/lib/libproton_drive_sdk.so"
test -s "$vendor_dir/lib/libproton_crypto.so"
test -s "$vendor_dir/lib/libe_sqlite3.so"

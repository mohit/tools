#!/bin/sh
# Fails while Google OAuth tokens are stored in UserDefaults or sent with a
# client secret. Passes once those tokens are kept in the Keychain with
# this-device-only accessibility and the token requests use PKCE.
set -eu

cd "$(dirname "$0")"
ROOT="$(pwd)"
SOURCE="$ROOT/../../PersonalAssistant/Services/GoogleAuthService.swift"

if [ -n "${SWIFTC:-}" ]; then
    SWIFT_BIN="$SWIFTC"
elif command -v swiftc >/dev/null 2>&1; then
    SWIFT_BIN="$(command -v swiftc)"
elif [ -x "$HOME/swift-install/usr/bin/swiftc" ]; then
    SWIFT_BIN="$HOME/swift-install/usr/bin/swiftc"
else
    echo "swiftc not found. Set SWIFTC to the toolchain compiler." >&2
    exit 127
fi

BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT

"$SWIFT_BIN" -swift-version 5 -parse-as-library -emit-library -emit-module \
    -module-name AuthenticationServices \
    -emit-module-path "$BUILD/AuthenticationServices.swiftmodule" \
    -o "$BUILD/libAuthenticationServices.so" \
    "$ROOT/Stubs/AuthenticationServices.swift"

"$SWIFT_BIN" -swift-version 5 -parse-as-library -emit-library -emit-module \
    -module-name Security \
    -emit-module-path "$BUILD/Security.swiftmodule" \
    -o "$BUILD/libSecurity.so" \
    "$ROOT/Stubs/Security.swift"

"$SWIFT_BIN" -swift-version 5 -I "$BUILD" -L "$BUILD" \
    -lAuthenticationServices -lSecurity \
    -o "$BUILD/GoogleAuthCredentialStorageTests" \
    "$SOURCE" \
    "$ROOT/CredentialStorageTests.swift"

export LD_LIBRARY_PATH="$BUILD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
# Refuse any token request that escapes the local URLProtocol.
export http_proxy="http://127.0.0.1:9"
export https_proxy="http://127.0.0.1:9"
export HTTP_PROXY="http://127.0.0.1:9"
export HTTPS_PROXY="http://127.0.0.1:9"

status=0
for name in sign-in refresh-read refresh-write restore sign-out; do
    home="$(mktemp -d)"
    if ! HOME="$home" XDG_CONFIG_HOME="$home" "$BUILD/GoogleAuthCredentialStorageTests" "$name"; then
        status=1
    fi
    rm -rf "$home"
done

exit "$status"

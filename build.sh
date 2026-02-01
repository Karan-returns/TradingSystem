#!/bin/bash
set -e

# -----------------------------
# Detect OS
# -----------------------------
OS_NAME=$(uname -s)
echo "Detected OS: $OS_NAME"

# -----------------------------
# Install BUILD TOOLS ONLY
# -----------------------------
if [ "$OS_NAME" = "Linux" ]; then
    if [ -f /etc/debian_version ]; then
        sudo apt-get update
        sudo apt-get install -y \
            build-essential \
            cmake \
            git \
            pkg-config \
            autoconf \
            autoconf-archive \
            automake \
            libtool \
            unzip \
            tar \
            zip
    fi

elif [ "$OS_NAME" = "Darwin" ]; then
    if ! command -v brew >/dev/null 2>&1; then
        echo "Homebrew required"
        exit 1
    fi
    brew install cmake git pkg-config autoconf automake libtool
fi

# -----------------------------
# Repo-local vcpkg
# -----------------------------
VCPKG_ROOT="$(pwd)/vcpkg"

if [ ! -d "$VCPKG_ROOT" ]; then
    echo "Cloning vcpkg into project..."
    git clone https://github.com/microsoft/vcpkg.git "$VCPKG_ROOT"
    "$VCPKG_ROOT/bootstrap-vcpkg.sh"
fi

VCPKG_TOOLCHAIN="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"

# -----------------------------
# Configure
# -----------------------------
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_TOOLCHAIN"

# -----------------------------
# Build
# -----------------------------
cmake --build build -j$(nproc 2>/dev/null || sysctl -n hw.ncpu)

echo "Build complete."

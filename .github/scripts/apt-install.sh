#!/bin/sh
# apt-get install that also works on ubuntu-26.04 runner images shipping
# without the Ubuntu archive in their apt sources (only packages.microsoft.com).
set -eu
sudo apt-get update
if ! apt-cache show "$1" > /dev/null 2>&1; then
    echo "deb http://archive.ubuntu.com/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") main universe" |
        sudo tee /etc/apt/sources.list.d/ubuntu-archive.list
    sudo apt-get update
fi
sudo apt-get install -y "$@"

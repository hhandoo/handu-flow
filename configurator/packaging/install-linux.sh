#!/bin/sh
# Puts the app into your own applications menu. No administrator rights are needed.
#   ./install.sh            install, or replace an older version
#   ./install.sh --remove   remove it; your projects and backups stay
set -eu

name=handu-flow-configurator
data="${XDG_DATA_HOME:-$HOME/.local/share}"
target="$data/$name"
entry="$data/applications/$name.desktop"
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd -P)

if [ "${1:-}" = "--remove" ]; then
    # Only a folder that holds this app is removed.
    if [ -x "$target/$name" ] && [ -d "$target/_internal" ]; then rm -rf -- "$target"; fi
    rm -f -- "$entry"
    echo "Removed."
    exit 0
fi

if [ -e "$target" ] && [ "$here" = "$(CDPATH='' cd -- "$target" && pwd -P)" ]; then
    echo "This is the installed copy already."
    exit 0
fi
if [ -e "$target" ] && [ ! -x "$target/$name" ]; then
    echo "$target exists and is not this app. Nothing was changed." >&2
    exit 1
fi

mkdir -p -- "$data/applications"
new="$target.new.$$"
cp -R -- "$here" "$new"
rm -rf -- "$target"
mv -- "$new" "$target"

# In a desktop entry, a quoted program name needs \ before these characters.
program=$(printf '%s' "$target/$name" | sed -e 's/[\\"`$]/\\\\&/g' -e 's/%/%%/g')
cat > "$entry" <<ENTRY
[Desktop Entry]
Type=Application
Name=handu-flow configurator
Comment=Edit the configuration of a handu-flow project
Exec="$program"
Icon=$target/_internal/handuflow_configurator/ui/logo.png
Terminal=false
Categories=Development;Database;
ENTRY
echo "Installed in $target. Start it from your applications menu."

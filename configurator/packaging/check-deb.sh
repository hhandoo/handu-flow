#!/bin/sh
# Installs the Debian package as its users do, checks it, and removes it again:
#   check-deb.sh <package.deb> <temporary folder> <project>
# For a throwaway system without a desktop: a library that the package forgot to ask for is
# found only where nothing else has brought it along. Uses sudo unless it runs as root.
set -eu

name=handu-flow-configurator
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd -P)
package=$(realpath -- "$1")
root=sudo
if [ "$(id -u)" = 0 ]; then root=; fi
export DEBIAN_FRONTEND=noninteractive

mkdir -p -- "$2"
$root apt-get update -q
$root apt-get install --yes -q --no-install-recommends "$package"

# Before anything else is installed. The app starts with its own folder as the first place for
# libraries; ldd reads only programs and libraries.
LD_LIBRARY_PATH="/opt/$name/_internal" find "/opt/$name" -type f \( -name '*.so' -o -name '*.so.*' -o -perm -u+x \) \
    -exec ldd {} + > "$2/libraries.txt" 2>/dev/null || true
test "$(grep -c '=>' "$2/libraries.txt")" -gt 1000
if grep 'not found' "$2/libraries.txt" | sort | uniq -c | grep .; then
    echo "The package does not ask for these libraries." >&2
    exit 1
fi
test "$(realpath "$(command -v $name)")" = "/opt/$name/$name"
test -f "/usr/share/applications/$name.desktop"

$root apt-get install --yes -q --no-install-recommends xvfb xauth openbox python3
xvfb-run -a "$here/with-desktop.sh" python3 "$here/check_app.py" "/opt/$name" "$2/check" "$3"

$root apt-get purge --yes -q "$name"
test ! -e "/opt/$name"
test ! -e "/usr/bin/$name"
test ! -e "/usr/share/applications/$name.desktop"

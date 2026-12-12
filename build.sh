#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p build dist
javac --release 17 -encoding UTF-8 -d build src/main/java/io/nidhogg/webhook/*.java
jar --create --file dist/app.jar --main-class io.nidhogg.webhook.Main -C build .

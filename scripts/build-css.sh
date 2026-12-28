#!/bin/sh
# Regenerates templates/app.css, the utility classes used by templates/index.html.
# Run it after using a Tailwind class in index.html that was not used before.
#
# Needs the standalone Tailwind CSS v3 binary (no Node.js), from
# https://github.com/tailwindlabs/tailwindcss/releases/tag/v3.4.17
# either on PATH as "tailwindcss" or named by $TAILWIND.
set -eu
cd "$(dirname "$0")/.."
printf '@tailwind base;\n@tailwind components;\n@tailwind utilities;\n' |
  "${TAILWIND:-tailwindcss}" -c scripts/tailwind.config.js -i - -o templates/app.css --minify

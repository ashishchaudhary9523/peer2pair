#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if command -v node >/dev/null 2>&1; then
    node src/test/js/omni-js-tests.js
elif [ -x /System/Library/Frameworks/JavaScriptCore.framework/Versions/A/Helpers/jsc ]; then
    /System/Library/Frameworks/JavaScriptCore.framework/Versions/A/Helpers/jsc src/test/js/omni-js-tests.js
else
    echo "No node or JavaScriptCore runtime found; JS pure-logic tests skipped." >&2
    exit 127
fi
# Syntax-check all browser scripts
SCRIPTS=()
for f in src/main/resources/static/js/*.js; do SCRIPTS+=("$f"); done
if command -v node >/dev/null 2>&1; then
    for f in "${SCRIPTS[@]}"; do node --check "$f"; done
else
    node_check="$(mktemp)"
    python3 - "$node_check" "${SCRIPTS[@]}" <<'PY'
import json, sys
out = sys.argv[1]
files = sys.argv[2:]
with open(out, 'w') as f:
    f.write('var files = ' + json.dumps(files) + ';\n')
    f.write('var ok = true; for (var f of files) { try { new Function(readFile(f)); } catch (e) { print("SYNTAX ERROR " + f + ": " + e); ok = false; } } if (!ok) throw new Error("JS syntax errors");\n')
PY
    /System/Library/Frameworks/JavaScriptCore.framework/Versions/A/Helpers/jsc "$node_check"
    rm -f "$node_check"
fi
echo "JS syntax checks passed."

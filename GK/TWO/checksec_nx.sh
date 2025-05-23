#!/bin/sh

echo "NX Check | File: $1"

# Use readelf to find GNU_STACK flags
if readelf -l "$1" 2>/dev/null | grep -q 'GNU_STACK'; then
    if readelf -l "$1" | grep 'GNU_STACK' | grep -q 'RWE'; then
        echo "❌ NX disabled (executable stack)"
    else
        echo "✅ NX enabled (non-executable stack)"
    fi
else
    echo "⚠️  Could not determine NX status (no GNU_STACK info)"
fi


#!/bin/bash
# Scan for Unicode bidi and zero-width control characters.
#
# Trojan Source (CVE-2021-42574) and related attacks embed bidi or
# zero-width codepoints in source files so that malicious code reads as
# benign: the compiler, or here the Python parser, sees one program and
# the reviewer sees another. This script refuses to let any of those
# codepoints land in the tree.
#
# Usage:
#   check-bidi.sh                   Scan the whole tree (git ls-files).
#   check-bidi.sh FILE [FILE ...]   Scan explicitly listed files
#                                   (as used by the pre-commit hook).
#
# Exits 0 on clean, 1 if any suspicious codepoints are found, 2 if a
# file could not be scanned.

set -euo pipefail

# Bidi override / isolate controls (CVE-2021-42574):
#   U+202A .. U+202E LRE RLE PDF LRO RLO
#   U+2066 .. U+2069 LRI RLI FSI PDI
# Zero-width and related spoofing chars:
#   U+200B .. U+200F ZWSP ZWNJ ZWJ LRM RLM
#   U+FEFF           BOM / ZWNBSP
#
# Both classes are one PCRE character class. The files are read as
# bytes; grep -P with LC_ALL=C.UTF-8 interprets the pattern as Unicode
# codepoints in the input.
#
# tools/wave0-scan.sh reads this line, as written, to scan commit
# messages and patches for the same class; keep it a single
# single-quoted assignment, or that scan dies.
PATTERN='[\x{202a}-\x{202e}\x{2066}-\x{2069}\x{200b}-\x{200f}\x{feff}]'

if [ $# -eq 0 ]; then
    # A failing process substitution is invisible to set -e, so read
    # the list into a variable and let the assignment's status stop us.
    LISTING="$(git ls-files)" || { echo "check-bidi: git ls-files failed" >&2; exit 2; }
    mapfile -t FILES <<< "$LISTING"
else
    FILES=("$@")
fi

if [ ${#FILES[@]} -eq 0 ] || { [ ${#FILES[@]} -eq 1 ] && [ -z "${FILES[0]}" ]; }; then
    echo "check-bidi: no files to scan."
    exit 0
fi

# Filter to regular files that exist. Pre-commit passes deleted paths
# at commit time, and git ls-files includes symlinks.
EXISTING=()
for f in "${FILES[@]}"; do
    if [ -f "$f" ]; then
        EXISTING+=("$f")
    fi
done

if [ ${#EXISTING[@]} -eq 0 ]; then
    exit 0
fi

FOUND=0
UNSCANNED=0
# One grep per file, so the error output names the file and line. grep
# exits 1 on no match, 0 on match, 2 on error -- a match is a failure,
# no match is success, and an error is neither: a file grep could not
# read has not been shown to be clean. -a reads binary files as text,
# because grep -I would report a file with a NUL byte as clean having
# scanned none of it; bytes that are not valid UTF-8 make grep -P exit
# 2, so such a file is reported unscanned rather than clean.
for f in "${EXISTING[@]}"; do
    rc=0
    LC_ALL=C.UTF-8 grep -naP "$PATTERN" -- "$f" || rc=$?
    case $rc in
        0)
            echo "check-bidi: suspicious Unicode codepoint in $f" >&2
            FOUND=1
            ;;
        1) ;;
        *)
            echo "check-bidi: could not scan $f (grep exited $rc)" >&2
            UNSCANNED=1
            ;;
    esac
done

if [ $FOUND -ne 0 ]; then
    echo "" >&2
    echo "check-bidi: one or more files contain bidi or zero-width" >&2
    echo "control characters. These are associated with Trojan Source" >&2
    echo "attacks (CVE-2021-42574). Review carefully and remove, or" >&2
    echo "contact a maintainer if the codepoint is intentional." >&2
    exit 1
fi

if [ $UNSCANNED -ne 0 ]; then
    exit 2
fi

exit 0

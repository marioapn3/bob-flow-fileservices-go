#!/bin/sh
set -eu

for domain in upload media; do
    leaf="blob-flow/internal/$domain/domain"
    application="blob-flow/internal/$domain/application"
    actual=$(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' "$leaf" | sed '/^$/d')
    if [ "$actual" != "$leaf" ]; then
        printf 'Unexpected dependency in %s\n%s\n' "$leaf" "$actual" >&2
        exit 1
    fi
    actual=$(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' "$application" | sed '/^$/d')
    if [ "$actual" != "$(printf '%s\n%s' "$leaf" "$application")" ]; then
        printf 'Unexpected dependency in %s\n%s\n' "$application" "$actual" >&2
        exit 1
    fi
done


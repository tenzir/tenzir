#!/bin/sh
# runner: shell
# timeout: 120
set -eu

# Exercise real argument registration in fresh processes, not the shared
# suite's v7 override. TENZIR_BINARY is a command line, such as `tenzir run`.
unset TENZIR_TEST_INFER_TYPES_BY_DEFAULT
tenzir() {
  # shellcheck disable=SC2086
  $TENZIR_BINARY --bare-mode --nova=true "$@"
}

errors=$(mktemp)
trap 'rm -f "$errors"' EXIT

check() {
  option="$1"
  kind="$2"
  expected="{\"kind\":\"$kind\"}"
  actual=$(tenzir "from {x: r#\"\"10.0.0.1\"\"#}
    this = {kind: type_kind(x.parse_json($option))}
    write_ndjson")
  test "$actual" = "$expected"
  actual=$(printf '{"x":"10.0.0.1"}\n' | tenzir "from_stdin { read_json $option }
    this = {kind: type_kind(x)}
    write_ndjson")
  test "$actual" = "$expected"
  actual=$(printf 'x\n10.0.0.1\n' | tenzir "from_stdin { read_csv $option }
    this = {kind: type_kind(x)}
    write_ndjson")
  test "$actual" = "$expected"
}

reject() {
  option="$1"
  if tenzir "from {x: \"{}\"} | this = x.parse_json($option)" 2>"$errors"; then
    echo "parse_json unexpectedly accepted $option"
    exit 1
  fi
  grep -q 'named argument .* does not exist' "$errors"
  for reader in read_json read_csv; do
    if tenzir "from_stdin { $reader $option }" </dev/null 2>"$errors"; then
      echo "$reader unexpectedly accepted $option"
      exit 1
    fi
    grep -q 'named argument .* does not exist' "$errors"
  done
}

legacy=$(tenzir 'version | this = {legacy: major < 7} | write_ndjson')
case "$legacy" in
  '{"legacy":true}')
    check '' ip
    check raw=false ip
    check raw=true string
    reject infer_types=true
    ;;
  '{"legacy":false}')
    check '' string
    check infer_types=false string
    check infer_types=true ip
    reject raw=true
    ;;
  *)
    echo "unexpected version response: $legacy"
    exit 1
    ;;
esac

# Also verify both explicit override values, regardless of the build's major.
export TENZIR_TEST_INFER_TYPES_BY_DEFAULT=false
check '' string
check infer_types=true ip
reject raw=true
export TENZIR_TEST_INFER_TYPES_BY_DEFAULT=true
check '' ip
check raw=true string
reject infer_types=true

echo 'parser inference compatibility: ok'

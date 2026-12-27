#!/usr/bin/env bash
set -euo pipefail
dink=${DINK_BIN:-./dink}
role() {
  "$dink" --namespace test --scope "$1" --reserved-slots 2 --print-slot-role
}
jq -en --argjson a "$(role alpha)" --argjson b "$(role beta)" '
  def names: [.rules[].resourceNames[]?] | unique;
  def targets($resource): [.rules[] | select(.resources | index($resource)) | .resourceNames[]?] | unique;
  ($a | targets("pods")) as $pods |
  ($pods | length == 2) and
  (["pods/log","pods/exec","pods/attach","pods/portforward"] | all(.[]; . as $r | ($a | targets($r)) == $pods)) and
  (($a | names) - ($b | names) == ($a | names)) and
  ($a.rules | all(.[]; (.resourceNames or .verbs == ["create"]) and
    (.resources | index("secrets") == null) and
    (.verbs | index("list") == null)))'
if "$dink" --namespace test --scope alpha --reserved-slots 0 --print-slot-role 2>/dev/null; then
  exit 1
fi

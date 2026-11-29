{
  lib,
  pkgs,
  sbomnix,
  package,
}:
let
  packageDrvPath = builtins.unsafeDiscardOutputDependency package.unchecked.drvPath;
  vendoredSpdx = ../vendored.spdx;
  inherit (package) version;
  releaseUrl = "https://github.com/tenzir/tenzir/releases/tag/v${version}";
  # Packages that bundle proprietary components, such as the platform CLI,
  # declare `unfree` next to Apache-2.0 in their license metadata.
  isProprietary = lib.elem lib.licenses.unfree (lib.toList (package.meta.license or [ ]));
in
pkgs.writeScriptBin "generate" ''
  #!${pkgs.runtimeShell}
  TMP="$(mktemp -d)"
  OUTPUT="$1"
  if [ -z "$OUTPUT" ]; then
    OUTPUT="tenzir.spdx.json"
  fi
  mkdir -p "$(dirname "$OUTPUT")"
  echo "Writing intermediate files to $TMP"
  echo "Converting vendored spdx info from KV to JSON"
  ${pkgs.python3Packages.spdx-tools}/bin/pyspdxtools -i ${vendoredSpdx} -o $TMP/vendored.spdx.json
  echo "Stamping the release metadata"
  created="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  ${pkgs.jq}/bin/jq --arg created "$created" '
    .documentNamespace = "${releaseUrl}/sbom/" + $created
    | .creationInfo.created = $created
    | (.packages[] | select(.SPDXID == "SPDXRef-Tenzir")) |= (
        .versionInfo = "${version}"
        | .downloadLocation = "${releaseUrl}"
      )' $TMP/vendored.spdx.json > $TMP/vendored-stamped.spdx.json
  mv $TMP/vendored-stamped.spdx.json $TMP/vendored.spdx.json
  ${lib.optionalString isProprietary ''
    echo "Declaring the proprietary components of the Tenzir package"
    ${pkgs.jq}/bin/jq --rawfile text ${../cmake/LICENSE-PROPRIETARY} '
      (.packages[] | select(.SPDXID == "SPDXRef-Tenzir") | .licenseConcluded)
        = "Apache-2.0 AND LicenseRef-Tenzir-Proprietary"
      | .hasExtractedLicensingInfos = (.hasExtractedLicensingInfos // []) + [{
          licenseId: "LicenseRef-Tenzir-Proprietary",
          name: "Tenzir Proprietary License",
          extractedText: $text
        }]' $TMP/vendored.spdx.json > $TMP/vendored-proprietary.spdx.json
    mv $TMP/vendored-proprietary.spdx.json $TMP/vendored.spdx.json
  ''}
  echo "Deriving SPDX from the Nix package"
  ${sbomnix}/bin/sbomnix --buildtime ${packageDrvPath} \
    --spdx=$TMP/nix.spdx.json \
    --csv=/dev/null \
    --cdx=/dev/null
  echo "Replacing the inferred SPDXID for Tenzir with a static id"
  name=''$(${pkgs.jq}/bin/jq -r '.name' $TMP/nix.spdx.json)
  sed -i "s|$name|SPDXRef-Tenzir|g" $TMP/nix.spdx.json
  echo "Removing the generated Tenzir package entry"
  ${pkgs.jq}/bin/jq 'del(.packages[] | select(.SPDXID == "SPDXRef-Tenzir"))' $TMP/nix.spdx.json > $TMP/nix2.spdx.json
  echo "Merging the SPDX JSON files"
  ${pkgs.jq}/bin/jq -s 'def deepmerge(a;b):
    reduce b[] as $item (a;
      reduce ($item | keys_unsorted[]) as $key (.;
        $item[$key] as $val | ($val | type) as $type | .[$key] = if ($type == "object") then
          deepmerge({}; [if .[$key] == null then {} else .[$key] end, $val])
        elif ($type == "array") then
          (.[$key] + $val | unique)
        else
          $val
        end)
      );
    deepmerge({}; .)' $TMP/nix2.spdx.json $TMP/vendored.spdx.json > $TMP/nix3.spdx.json
  echo "Sorting the output"
  ${pkgs.jq}/bin/jq '.packages|=sort_by(.name)|.relationships|=sort_by(.spdxElementId,.relatedSpdxElement)' $TMP/nix3.spdx.json > "$OUTPUT"
  echo "Wrote $OUTPUT"
''

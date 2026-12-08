# Tenzir from its static release binaries, which include the proprietary
# plugins and the platform CLI. Each release regenerates this file to point at
# its own artifacts; do not edit it by hand.
{
  description = "Tenzir, from its release binaries";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/3b454549718018467a25fc5d40a910132dc45709";
  };

  outputs =
    { self, nixpkgs }:
    let
      inherit (nixpkgs) lib;
      version = "7.0.0-rc.13";
      # The release artifact platform and tarball hash of each system.
      artifacts = {
        x86_64-linux = {
          platform = "x86_64-linux";
          hash = "sha256-u+PesHQfboITmoMWpVXt12yRzZYlzmqony3H6g5dVQg=";
        };
        aarch64-linux = {
          platform = "aarch64-linux";
          hash = "sha256-Xt6M1V/3i1lD7Wq9mMvbrzEaF1GNMHETL7/zv23W6Eg=";
        };
        aarch64-darwin = {
          platform = "arm64-darwin";
          hash = "sha256-tGIyu4kuc15BtAMB0y6FQ1qY9bhgYhjVlm2Z4S4hbFg=";
        };
      };
      package =
        {
          stdenv,
          stdenvNoCC,
          fetchurl,
          makeBinaryWrapper,
          patchelf,
          python313,
          runCommand,
        }:
        let
          artifact = artifacts.${stdenvNoCC.hostPlatform.system};
          # The `python` operator installs bundled manylinux wheels, which need
          # a C++ runtime that a Nix interpreter does not find. Loading it into
          # the interpreter itself keeps it out of the environment of every
          # other process the engine spawns.
          python =
            if stdenvNoCC.hostPlatform.isLinux then
              runCommand "python3-manylinux-${python313.version}" { nativeBuildInputs = [ patchelf ]; } ''
                mkdir -p $out/bin
                for path in ${python313}/*; do
                  [ "$(basename "$path")" = bin ] || ln -s "$path" $out/
                done
                cp ${python313}/bin/python${python313.pythonVersion} $out/bin/
                chmod u+w $out/bin/python${python313.pythonVersion}
                patchelf --add-needed libstdc++.so.6 --add-rpath ${lib.getLib stdenv.cc.cc}/lib \
                  $out/bin/python${python313.pythonVersion}
                ln -s python${python313.pythonVersion} $out/bin/python3
              ''
            else
              python313;
        in
        stdenvNoCC.mkDerivation {
          pname = "tenzir";
          inherit version;

          src = fetchurl {
            url = "https://github.com/tenzir/tenzir/releases/download/v${version}/tenzir-${version}-${artifact.platform}-static.tar.gz";
            inherit (artifact) hash;
          };
          sourceRoot = "opt/tenzir";

          nativeBuildInputs = [ makeBinaryWrapper ];

          dontConfigure = true;
          dontBuild = true;
          # The binaries are static, and the macOS ones are signed and notarized.
          dontFixup = true;

          installPhase = ''
            runHook preInstall
            mkdir -p $out
            cp -R . $out/
            for program in $out/bin/*; do
              wrapProgram "$program" \
                --inherit-argv0 \
                --prefix PATH : ${lib.makeBinPath [ python ]}
            done
            runHook postInstall
          '';

          doInstallCheck = stdenvNoCC.buildPlatform.canExecute stdenvNoCC.hostPlatform;
          installCheckPhase = ''
            runHook preInstallCheck
            HOME="$TMPDIR" $out/bin/tenzir --version | grep -F ${lib.escapeShellArg "v${version}"}
            runHook postInstallCheck
          '';

          meta = {
            description = "Data pipelines for security teams";
            homepage = "https://tenzir.com";
            license = lib.licenses.unfree;
            sourceProvenance = [ lib.sourceTypes.binaryNativeCode ];
            platforms = builtins.attrNames artifacts;
            mainProgram = "tenzir";
          };
        };
      forAllSystems =
        f:
        lib.genAttrs (builtins.attrNames artifacts) (
          system:
          f (
            import nixpkgs {
              inherit system;
              config.allowUnfreePredicate = pkg: lib.getName pkg == "tenzir";
            }
          )
        );
    in
    {
      packages = forAllSystems (pkgs: rec {
        tenzir = pkgs.callPackage package { };
        default = tenzir;
      });
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [ self.packages.${pkgs.stdenv.hostPlatform.system}.tenzir ];
        };
      });
    };
}

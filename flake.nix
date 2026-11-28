{
  description = "Tenzir as a standalone app or NixOS module";

  nixConfig = {
    extra-substituters = [ "https://tenzir.cachix.org" ];
    extra-trusted-public-keys = [
      "tenzir.cachix.org-1:+MLwldLx9GLGLsi9mDr5RrVYyI64iVobWpntJaPM50E="
    ];
    extra-sandbox-paths = [ "/tmp/tenzir-ccache?" ];
  };

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/3b454549718018467a25fc5d40a910132dc45709";
    flake-compat.url = "github:edolstra/flake-compat";
    flake-compat.flake = false;
    flake-utils.url = "github:numtide/flake-utils";
    nix2container.url = "github:nlewo/nix2container";
    nix2container.inputs.nixpkgs.follows = "nixpkgs";
    sbomnix.url = "github:tiiuae/sbomnix";
    sbomnix.inputs.nixpkgs.follows = "nixpkgs";

    treefmt-nix = {
      url = "github:numtide/treefmt-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    pyproject-nix = {
      url = "github:pyproject-nix/pyproject.nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    uv2nix = {
      url = "github:pyproject-nix/uv2nix";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    pyproject-build-systems = {
      url = "github:pyproject-nix/build-system-pkgs";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.uv2nix.follows = "uv2nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
      ...
    }@inputs:
    {
      nixosModules.tenzir = {
        imports = [
          ./nix/module.nix
        ];
        _module.args = {
          inherit (self.packages."x86_64-linux") tenzir;
        };
      };
    }
    // flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ] (
      system:
      let
        overlay = import ./nix/overlay.nix;
        pkgs = import nixpkgs {
          inherit system;
          overlays = [ overlay ];
          # Allow evaluating the combined proprietary Tenzir packages from this
          # flake while still flagging them as unfree in meta.license.
          config.allowUnfreePredicate =
            pkg:
            let
              name = nixpkgs.lib.getName pkg;
            in
            name == "tenzir" || name == "tenzir-platform" || nixpkgs.lib.hasPrefix "tenzir-plugin-" name;
        };
        platformCli =
          if builtins.pathExists ../platform then
            pkgs.callPackage ./nix/tenzir-platform/package.nix {
              src = ../platform;
              # Use the prebuilt compiler on macOS; Linux needs our static Bun.
              inherit (nixpkgs.legacyPackages.${system}) bun;
            }
          else
            null;
        tenzirPythonPkgs = pkgs.callPackage ./python {
          inherit (inputs) uv2nix pyproject-nix pyproject-build-systems;
        };
        package = pkgs.callPackages ./nix/package.nix {
          nix2container = inputs.nix2container.packages.${system};
          inherit platformCli tenzirPythonPkgs;
        };
        package-clang = pkgs.callPackages ./nix/package.nix {
          nix2container = inputs.nix2container.packages.${system};
          inherit platformCli tenzirPythonPkgs;
          forceClang = true;
        };
        treefmtEval = inputs.treefmt-nix.lib.evalModule pkgs ./nix/treefmt.nix;
      in
      {
        packages =
          flake-utils.lib.flattenTree (
            {
              inherit (package) tenzir-de;
              inherit (package) tenzir-de-static;
              inherit (package) tenzir;
              inherit (package) tenzir-static;
              tenzir-de-clang = package-clang.tenzir-de;
              tenzir-de-static-clang = package-clang.tenzir-de-static;
              tenzir-clang = package-clang.tenzir;
              tenzir-static-clang = package-clang.tenzir-static;
              integration-test-shell = pkgs.mkShell {
                packages = package.tenzir-integration-test-deps ++ [ pkgs.go ];
              };
            }
            // pkgs.lib.optionalAttrs (platformCli != null) {
              tenzir-platform = platformCli;
            }
          )
          // {
            default = self.packages.${system}.tenzir-static;
            format = pkgs.callPackage ./nix/format.nix { inherit treefmtEval; };
            # Run with `nix run .#generate-sbom`, output is written to tenzir.spdx.json.
            generate-sbom = pkgs.callPackage ./nix/generate-sbom.nix {
              package = self.packages.${system}.tenzir-de-static;
            };
          };
        legacyPackages = pkgs;
        devShells.default = import ./shell.nix { inherit system; };
        formatter = self.packages.${system}.format;
        checks = {
          # Disabled until the custom Style Check workflow is aligned.
          #formatting = treefmtEval.config.build.check self;
        };
      }
    );
}

{ callPackage, toImageFn, ... }@args:
let
  pkgFun =
    {
      self,
      lib,
      stdenv,
      callPackage,
      tenzir-source,
      tenzirPythonPkgs,
      platformCli ? null,
      caf,
      curl-ws,
      iconv,
      lz4,
      zstd,
      expat,
      tzdata,
      # Defaults to null because it is omitted for the developer edition build.
      tenzir-plugins-source ? null,
      # The sibling `deployment/` project. When set, the build includes the
      # `tenzir-up` persona.
      deployment-source ? null,
      catch2_3,
      extraPlugins ? [ ],
      symlinkJoin,
      extraCmakeFlags ? [ ],
      python313,
      uv,
      uv-bin,
      pkgsBuildBuild,
      pkgsBuildHost,
      makeBinaryWrapper,
      ...
    }:
    let
      inherit (stdenv.hostPlatform) isStatic;
      deploymentTests =
        deployment-source != null
        && stdenv.hostPlatform.isLinux
        && stdenv.buildPlatform.canExecute stdenv.hostPlatform;

      version = (builtins.fromJSON (builtins.readFile ./../../version.json)).tenzir-version;

      hasProprietary =
        tenzir-plugins-source != null
        || deployment-source != null
        || platformCli != null
        || extraPlugins != [ ];
      extraPlugins' = map (x: "extra-plugins/${baseNameOf x}") extraPlugins;
      privatePluginNames = import ./plugins/names.nix;
      # Snowflake loads a shared ADBC driver, unavailable in static builds.
      excludedPluginNames = lib.optional isStatic "snowflake";
      tenzirPluginNames =
        if tenzir-plugins-source == null then
          [ ]
        else
          lib.subtractLists excludedPluginNames privatePluginNames;

      # The bare interpreter suffices: the `python` operator installs its
      # dependencies from the bundled wheels, which carry the full transitive
      # set, so nothing needs a site-packages environment at runtime.
      py3 =
        if stdenv.buildPlatform.canExecute stdenv.hostPlatform then pkgsBuildBuild.python313 else python313;

      allPluginSrcs = lib.genAttrs tenzirPluginNames (name: "${tenzir-plugins-source}/${name}");

      # Release builds compile line tables, which map addresses in stack
      # traces to source lines, but they would grow the packages by a third.
      # This moves them out of the binaries into the `debug` output, under the
      # build-ID layout that gdb, perf, and debuginfod clients look up. CI
      # uploads that output, and the shipped binaries keep their symbol tables.
      # dwz first moves the parts that repeat across translation units into
      # shared entries, which shrinks the debug info by 15-30% without changing
      # what symbolizers resolve.
      splitDebugInfo =
        dir:
        lib.optionalString stdenv.hostPlatform.isElf ''
          while IFS= read -r -d "" file; do
            if isELF "$file" && $READELF --sections --wide "$file" | grep -q ' \.debug_info '; then
              build_id=$($READELF --notes "$file" | sed -n 's/^ *Build ID: //p')
              if [[ -z "$build_id" ]]; then
                echo "$file has debug info but no build ID" >&2
                exit 1
              fi
              echo "splitting debug info of $file ($build_id)"
              ${lib.getExe pkgsBuildHost.dwz} --max-die-limit none "$file"
              mkdir -p "$debug/lib/debug/.build-id/''${build_id:0:2}"
              $OBJCOPY --only-keep-debug "$file" \
                "$debug/lib/debug/.build-id/''${build_id:0:2}/''${build_id:2}.debug"
              $OBJCOPY --strip-debug "$file"
            fi
          done < <(find ${dir} -type f -print0)
        '';

      withTenzirPluginsStatic =
        { prevLayer }:
        selection:
        let
          layerPlugins = selection allPluginSrcs;
          final =
            (self.override {
              extraPlugins = extraPlugins ++ layerPlugins;
            }).overrideAttrs
              (prevAttrs: {
                passthru = prevAttrs.passthru // {
                  asImage = toImage {
                    pkg = final;
                    plugins = [ ];
                  };
                  plugins = prevLayer.plugins ++ [ layerPlugins ];
                };
              });
        in
        final;

      withTenzirPlugins =
        { prevLayer }:
        selection:
        let
          # Keep this collection free of callPackage's override functions so
          # callers can select every plugin with builtins.attrValues.
          allPlugins = import ./plugins {
            inherit stdenv callPackage;
            tenzir = self;
            tenzir-plugins-srcs = allPluginSrcs;
          };
          layerPlugins = selection allPlugins;
          thisLayer = symlinkJoin {
            inherit (self)
              meta
              pname
              version
              name
              ;
            paths = [
              self
            ]
            ++ builtins.sort (lhs: rhs: lhs.name < rhs.name) (builtins.concatLists thisLayer.plugins);
            nativeBuildInputs = [ makeBinaryWrapper ];
            postBuild = ''
              rm $out/bin/tenzir
              makeWrapper ${lib.getExe self} $out/bin/tenzir \
                --inherit-argv0 \
                --set-default TENZIR_RUNTIME_PREFIX $out
            '';

            passthru = self.passthru // {
              plugins = prevLayer.plugins ++ [ layerPlugins ];
              withPlugins = withTenzirPlugins { prevLayer = thisLayer; };

              asImage = toImage {
                pkg = self;
                plugins = prevLayer.plugins ++ [ layerPlugins ];
              };
            };
          };
        in
        thisLayer;

      toImage = pkgsBuildHost.callPackage toImageFn {
        inherit isStatic;
        cacert = pkgsBuildHost.cacert-tenzir;
        # Match the bundled wheels, including for cross-built images.
        python3 = pkgsBuildHost.python313;
      };

      deps = callPackage ../dependencies.nix {
        inherit stdenv;
        curl = curl-ws;
      };

    in
    stdenv.mkDerivation (
      finalAttrs:
      (
        {
          inherit version;
          pname = "tenzir";
          src = tenzir-source;

          postUnpack =
            # The engine adds `../deployment` when it exists, so the sibling has
            # to land next to the unpacked source rather than inside it.
            lib.optionalString (deployment-source != null) ''
              cp -R ${deployment-source} deployment
              chmod -R u+w deployment
              # Hashed before the private plugins move out below, over the
              # sources as they are tracked, which is what CI tags the image
              # with and the platform finds in its history. A function of the
              # sources alone, so it changes only what they already change.
              tenzirSourceTag=$(
                PATH=${lib.getBin pkgsBuildBuild.gitMinimal}/bin:$PATH \
                  sh source/scripts/source-tag.sh files source deployment
              )
            ''
            + ''
              ${pkgsBuildHost.file}/bin/file /bin/sh
              # Private plugins are added separately through withPlugins. Remove
              # their bundled copies before CMake expands plugins/*, also avoiding
              # duplicate registration when static builds add extra-plugins/.
              for plugin in ${lib.escapeShellArgs privatePluginNames}; do
                rm -rf "source/plugins/$plugin"
              done
              mkdir -p source/extra-plugins
              for plug in ${lib.concatStringsSep " " extraPlugins}; do
                cp -R $plug source/extra-plugins/$(basename $plug)
              done
              chmod -R u+w source/extra-plugins
            '';

          outputs = [
            "out"
          ]
          ++ (if isStatic then [ "package" ] else [ "dev" ])
          ++ lib.optional stdenv.hostPlatform.isElf "debug";

          inherit (deps) nativeBuildInputs;
          inherit (deps) propagatedNativeBuildInputs;
          buildInputs = deps.buildInputs ++ lib.optional deploymentTests catch2_3;
          inherit (deps) propagatedBuildInputs;

          env = {
            POETRY_VIRTUALENVS_IN_PROJECT = 1;
            # Needed to statisfy the ORCs custom cmake modules.
            ZSTD_ROOT = lib.getDev zstd;
            LZ4_ROOT = lz4;
            #NIX_LDFLAGS = lib.optionalString (stdenv.cc.isClang && isStatic) "-L${empty-libgcc_eh}/lib";
            UV_PYTHON = "${lib.getBin py3}/bin/python3";
            NIX_LDFLAGS = lib.optionalString (
              stdenv.hostPlatform.isDarwin && stdenv.hostPlatform.isStatic
            ) "-L${lib.getDev iconv}/lib -liconv";
          };
          cmakeFlags = [
            "-DCMAKE_FIND_PACKAGE_PREFER_CONFIG=ON"
            "-DCAF_ROOT_DIR=${caf}"
            "-DTENZIR_ALLOCATOR=jemalloc"
            "-DTENZIR_ENABLE_RELOCATABLE_INSTALLATIONS=ON"
            "-DTENZIR_ENABLE_MANPAGES=OFF"
            "-DTENZIR_ENABLE_PCH=OFF"
            "-DTENZIR_ENABLE_BUNDLED_DEPENDENCIES=OFF"
            "-DTENZIR_PYTHON_DEPENDENCY_WHEELS=${tenzirPythonPkgs.tenzir-wheels}"
            "-DTENZIR_ENABLE_BUNDLED_UV=${lib.boolToString isStatic}"
            "-DTENZIR_ENABLE_FLUENT_BIT_SO_WORKAROUNDS=OFF"
            "-DTENZIR_PLUGINS=${lib.concatStringsSep ";" ([ "plugins/*" ] ++ extraPlugins')}"
            "-DTENZIR_PLUGINS_BLACKLIST=${lib.concatStringsSep ";" excludedPluginNames}"
            # Disabled for now, takes long to compile and integration tests give
            # reasonable coverage.
            "-DTENZIR_ENABLE_UNIT_TESTS=OFF"
            "-DTENZIR_GRPC_CPP_PLUGIN=${lib.getBin pkgsBuildHost.grpc}/bin/grpc_cpp_plugin"
            "-DTENZIR_ENABLE_DEPLOYMENT=${lib.boolToString (deployment-source != null)}"
            "-DTENZIR_ENABLE_DEPLOYMENT_TESTS=${lib.boolToString deploymentTests}"
            "-DTENZIR_PACKAGE_PROPRIETARY=${lib.boolToString hasProprietary}"
            # Resolves time zones in the build sandbox and in images without a
            # system time zone database.
            "-DTENZIR_ZONEINFO_DIR=${tzdata}/share/zoneinfo"
          ]
          ++ lib.optionals (isStatic && stdenv.hostPlatform.isx86_64) [
            "-DCMAKE_COMPILE_WARNING_AS_ERROR=ON"
          ]
          ++ lib.optionals (platformCli != null) [
            "-DTENZIR_PLATFORM_CLI_PATH=${lib.getExe platformCli}"
          ]
          ++ lib.optionals (builtins.any (x: x == "dev") finalAttrs.outputs) [
            "-DTENZIR_INSTALL_ARCHIVEDIR=${placeholder "dev"}/lib"
            "-DTENZIR_INSTALL_CMAKEDIR=${placeholder "dev"}/lib/cmake"
          ]
          ++ lib.optionals isStatic [
            # Hint paths for FindEXPAT module (CMake uses MODULE mode)
            "-DEXPAT_LIBRARY=${expat}/lib/libexpat.a"
            "-DEXPAT_INCLUDE_DIR=${lib.getDev expat}/include"
            "-UCMAKE_INSTALL_BINDIR"
            "-UCMAKE_INSTALL_SBINDIR"
            "-UCMAKE_INSTALL_INCLUDEDIR"
            "-UCMAKE_INSTALL_OLDINCLUDEDIR"
            "-UCMAKE_INSTALL_MANDIR"
            "-UCMAKE_INSTALL_INFODIR"
            "-UCMAKE_INSTALL_DOCDIR"
            "-UCMAKE_INSTALL_LIBDIR"
            "-UCMAKE_INSTALL_LIBEXECDIR"
            "-UCMAKE_INSTALL_LOCALEDIR"
            "-DCMAKE_INSTALL_PREFIX=/opt/tenzir"
            "-DCMAKE_INTERPROCEDURAL_OPTIMIZATION:BOOL=ON"
            "-DCPACK_GENERATOR=${if stdenv.hostPlatform.isDarwin then "TGZ;productbuild" else "TGZ;DEB;RPM"}"
            "-DTENZIR_UV_PATH:STRING=${lib.getExe uv-bin}"
            "-DTENZIR_ENABLE_STATIC_EXECUTABLE:BOOL=ON"
            "-DTENZIR_PACKAGE_FILE_NAME_SUFFIX=static"
          ]
          ++ lib.optionals stdenv.cc.isClang [
            "-DCMAKE_C_COMPILER_AR=${lib.getBin pkgsBuildHost.llvm}/bin/llvm-ar"
            "-DCMAKE_CXX_COMPILER_AR=${lib.getBin pkgsBuildHost.llvm}/bin/llvm-ar"
            "-DCMAKE_C_COMPILER_RANLIB=${lib.getBin pkgsBuildHost.llvm}/bin/llvm-ranlib"
            "-DCMAKE_CXX_COMPILER_RANLIB=${lib.getBin pkgsBuildHost.llvm}/bin/llvm-ranlib"
          ]
          ++ lib.optionals stdenv.hostPlatform.isx86_64 [
            "-DTENZIR_ENABLE_SSE3_INSTRUCTIONS=ON"
            "-DTENZIR_ENABLE_SSSE3_INSTRUCTIONS=ON"
            "-DTENZIR_ENABLE_SSE4_1_INSTRUCTIONS=ON"
            "-DTENZIR_ENABLE_SSE4_2_INSTRUCTIONS=ON"
            # AVX and up is disabled for compatibility.
            "-DTENZIR_ENABLE_AVX_INSTRUCTIONS=OFF"
            "-DTENZIR_ENABLE_AVX2_INSTRUCTIONS=OFF"
          ]
          ++ lib.optionals stdenv.hostPlatform.isDarwin [
            "-DCMAKE_OSX_DEPLOYMENT_TARGET=${finalAttrs.passthru.darwinDeploymentTarget}"
            # Want's to install into the users home, but that would be the
            # builder in the Nix context, and that doesn't make sense.
            "-DTENZIR_ENABLE_INIT_SYSTEM_INTEGRATION=OFF"
          ]
          ++ extraCmakeFlags;

          preConfigure = ''
            ${builtins.readFile ../build-tools.sh}
            version_build_metadata="$(basename $out | cut -d'-' -f 1)"
            cmakeFlagsArray+=("-DTENZIR_VERSION_BUILD_METADATA=$version_build_metadata")
            if [ -n "''${tenzirSourceTag-}" ]; then
              cmakeFlagsArray+=("-DTENZIR_SOURCE_TAG=$tenzirSourceTag")
            fi
          '';

          hardeningDisable =
            lib.optionals isStatic [
              "fortify"
              "pic"
            ]
            ++ lib.optionals (stdenv.hostPlatform.isDarwin && stdenv.hostPlatform.isAarch64) [
              "stackclashprotection"
            ];

          preBuild =
            let
              memory_bytes_command = {
                Linux = "awk '/MemTotal/ {print $2 * 1024}' /proc/meminfo";
                Darwin = "${lib.getBin pkgsBuildHost.darwin.system_cmds}/bin/sysctl -n hw.memsize";
              };
            in
            ''
              echo "Reserving at least 2 GB per compilation unit."
              echo "Old NIX_BUILD_CORES = $NIX_BUILD_CORES"
              set -x
              memory_bytes="$(${memory_bytes_command.${stdenv.buildPlatform.uname.system}})"
              compile_mem_slots=$(( memory_bytes / 1024 / 1024 / 1024 / 2 ))
              NIX_BUILD_CORES=$(( compile_mem_slots < NIX_BUILD_CORES ? compile_mem_slots : NIX_BUILD_CORES ))
              export NIX_BUILD_CORES
              set +x
              echo "New NIX_BUILD_CORES = $NIX_BUILD_CORES"
            ''
            + lib.optionalString (isStatic && stdenv.hostPlatform.isLinux) ''
              # Needed for the RPM package.
              mkdir -p .var/lib
              export HOME=$(mktemp -d)
              cat << EOF > $HOME/.rpmmacros
              %_var                 $PWD/.var
              %_buildshell          $SHELL
              %_topdir              $PWD/rpmbuild
              %__strip              true
              EOF
              rpmdb --rebuilddb
            '';

          postBuild = lib.optionalString isStatic ''
            ${pkgsBuildHost.nukeReferences}/bin/nuke-refs bin/*
          '';

          # Deployment unit tests need the build tree; integration tests run
          # against the installed package in check.nix.
          doCheck = deploymentTests;
          checkPhase = ''
            runHook preCheck
            ctest --tests-regex '^deployment/' --parallel "$NIX_BUILD_CORES" \
              --output-on-failure --no-tests=error
            runHook postCheck
          '';
          doInstallCheck = false;

          dontStrip = true;

          # The static build splits before packaging, in its buildPhase. This
          # runs ahead of the fixup hooks so that the `debug` output exists
          # when they process it.
          preFixup = lib.optionalString (!isStatic) (splitDebugInfo "$out");

          # The static build needs no wrapper: it bundles uv, and a PATH entry
          # for the interpreter would point at a store path that does not exist
          # on the machines the static artifacts are unpacked on, while costing
          # every static closure the whole interpreter stack. The images set
          # UV_PYTHON themselves.
          postInstall = lib.optionalString (!isStatic) ''
            wrapProgram $out/bin/tenzir \
              --inherit-argv0 \
              --prefix PATH : ${
                lib.makeBinPath [
                  py3
                  uv
                ]
              }
          '';

          passthru = {
            bundledPluginRoot = "${tenzir-source}/plugins";
            excludedBundledPluginNames = privatePluginNames ++ excludedPluginNames;
            darwinDeploymentTarget = "26.0";
            hasPlatformCli = platformCli != null;
            # The split debug info, also for the plugin layers of the dynamic
            # build, which are no derivations with outputs of their own.
            debugInfo = if stdenv.hostPlatform.isElf then finalAttrs.finalPackage.debug else null;
            plugins = [ ];
            withPlugins =
              if isStatic then
                withTenzirPluginsStatic {
                  prevLayer = self;
                }
              else
                withTenzirPlugins {
                  prevLayer = self;
                };

            asImage = toImage {
              pkg = self;
              plugins = [ ];
            };
          };

          meta = with lib; {
            description =
              if hasProprietary then "Security Data Pipelines" else "Open Source Security Data Pipelines";
            homepage = "https://www.tenzir.com/";
            # Set mainProgram so that all editions work with `nix run`.
            mainProgram = "tenzir";
            license =
              if hasProprietary then
                [
                  licenses.asl20
                  licenses.unfree
                ]
              else
                licenses.asl20;
            platforms = platforms.unix;
            maintainers = with maintainers; [ tobim ];
          };
        }
        # disallowedReferences does not work on darwin.
        // lib.optionalAttrs (isStatic && stdenv.hostPlatform.isLinux) {
          #disallowedReferences = [ tenzir-source ] ++ extraPlugins;
        }
        // lib.optionalAttrs isStatic {
          __noChroot = stdenv.hostPlatform.isDarwin;

          buildPhase = ''
            runHook preBuild
          ''
          # Append /usr/bin to PATH so CPack can find `pkgbuild`.
          + lib.optionalString stdenv.hostPlatform.isDarwin ''
            PATH=$PATH:/usr/bin
          ''
          + ''

            cmake --build . --parallel $NIX_BUILD_CORES
          ''
          # The packages are the release artifacts, so split the debug info
          # off in the build tree before CPack copies the binaries.
          + splitDebugInfo "libexec"
          + ''
            cmake --build . --target package --parallel $NIX_BUILD_CORES
            rm -rf package/_CPack_Packages

            runHook postBuild
          '';
          installPhase = ''
            runHook preInstall

            install -m 644 -Dt $package package/*

            mkdir -p $out
            tar -xf package/*.tar.gz --strip-components=2 -C $out

            runHook postInstall
          '';
          postFixup = ''
            rm -rf $out/nix-support
          '';
        }
      )
    );
  self' = callPackage pkgFun ({ self = self'; } // args);
in
self'

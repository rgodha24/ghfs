{
  pkgs,
  releases,
  system,
}: let
  inherit (pkgs) lib;
  version = "0.0.22";
  release = releases.${system};
  compilerSource = pkgs.fetchurl {
    url = "https://codeload.github.com/anomalyco/blood/tar.gz/refs/tags/v${version}";
    name = "blood-${version}-source.tar.gz";
    sha256 = "ea5e116076cce0174282de8d9c7b2ba24ef6f4e2511085ef8c5291ae9c4f0fcb";
  };
  toolchain = pkgs.stdenvNoCC.mkDerivation {
    pname = "blood";
    inherit version;
    src = pkgs.fetchurl {
      url = "https://github.com/anomalyco/blood/releases/download/v${version}/blood-${version}-${release.platform}.tar.gz";
      inherit (release) sha256;
    };
    sourceRoot = ".";
    # The standard library is tied to the exact compiler image.
    dontFixup = true;
    dontConfigure = true;
    dontBuild = true;
    nativeBuildInputs = lib.optionals pkgs.stdenv.isLinux [pkgs.patchelf pkgs.clang];
    installPhase = ''
      runHook preInstall
      mkdir -p "$out"/{bin,share/doc/blood}
      cp -r blood blood-dev "$out/bin/"
      cp LICENSE *.txt *.md "$out/share/doc/blood/"
      ${
        if pkgs.stdenv.isLinux
        then ''
          for exe in "$out/bin/blood" "$out/bin/blood-dev"; do
            patchelf --set-interpreter "${pkgs.stdenv.cc.bintools.dynamicLinker}" \
              --set-rpath "${lib.makeLibraryPath [pkgs.stdenv.cc.libc]}" "$exe"
          done
          # Changing the ELF loader changes Blood's image identity. Use the
          # supported command to build a matching sysroot from the same tag.
          mkdir compiler-src
          tar xf ${compilerSource} -C compiler-src --strip-components=1
          (cd compiler-src
            export BLOOD_CC="${compiler}" BLOOD_DAEMON=0 HOME="$TMPDIR/home"
            mkdir -p "$HOME"
            "$out/bin/blood" build --std-store "$out/bin/std-store"
          )
        ''
        else ''
          cp -r std-store "$out/bin/"
        ''
      }
      runHook postInstall
    '';
    meta = {
      homepage = "https://blood-lang.org";
      license = lib.licenses.mit;
      platforms = builtins.attrNames releases;
      mainProgram = "blood";
    };
  };
  # The stock minimal variant keeps TLS, HTTP/2 and gzip. Every CLI invocation
  # loads libcurl, including a cache hit that never touches the network.
  libraries = [pkgs.sqlite pkgs.curlMinimal] ++ lib.optionals pkgs.stdenv.isLinux [pkgs.fuse3];
  compiler = "${pkgs.clang}/bin/clang";
  ghfs = pkgs.clangStdenv.mkDerivation {
    pname = "ghfs";
    version = "0.3.0";
    src = lib.fileset.toSource {
      root = ../.;
      fileset = lib.fileset.unions [
        ../Makefile
        (lib.fileset.fileFilter (file: lib.any file.hasExt ["blood" "c" "h" "py"]) ../blood)
      ];
    };
    nativeBuildInputs = [toolchain pkgs.clang];
    buildInputs = libraries;
    nativeCheckInputs = [pkgs.python3];
    BLOOD_CC = compiler;
    BLOOD_DAEMON = "0";
    BLOOD_CPU = "generic";
    preBuild = ''
      export HOME="$TMPDIR/home"
      mkdir -p "$HOME"
    '';
    doCheck = true;
    __darwinAllowLocalNetworking = true;
    # Both targets depend on the phony build target. Reuse the exact binary
    # from buildPhase for tests and installation.
    checkFlags = ["--old-file=build"];
    installFlags = ["--old-file=build" "PREFIX=$(out)"];
    postInstall = ''
      mkdir -p "$out/share/doc/ghfs/blood"
      cp ${../LICENSE} "$out/share/doc/ghfs/LICENSE"
      cp ${toolchain}/share/doc/blood/{LICENSE,THIRD-PARTY-NOTICES.md,UNICODE-LICENSE.txt} "$out/share/doc/ghfs/blood/"
    '';
    doInstallCheck = true;
    installCheckPhase = ''
      runHook preInstallCheck
      "$out/bin/ghfs" --version | grep -Fx "ghfs $version (Blood)"
      runHook postInstallCheck
    '';
    meta = {
      description = "Read-only GitHub filesystem with a bounded local cache";
      homepage = "https://github.com/rgodha24/ghfs";
      license = lib.licenses.mit;
      mainProgram = "ghfs";
      platforms = builtins.attrNames releases;
    };
  };
in {
  inherit toolchain ghfs compiler libraries;
}

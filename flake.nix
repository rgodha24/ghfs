{
  description = "GHFS - GitHub Filesystem (Linux FUSE, macOS NFS)";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = {
    self,
    nixpkgs,
  }: let
    inherit (nixpkgs) lib;
    releases = import ./nix/releases.nix;
    forSystems = lib.genAttrs (builtins.attrNames releases);
    blood = forSystems (system:
      import ./nix/blood.nix {
        pkgs = nixpkgs.legacyPackages.${system};
        inherit releases system;
      });
  in {
    packages = forSystems (system: {
      default = blood.${system}.ghfs;
      blood = blood.${system}.ghfs;
      blood-toolchain = blood.${system}.toolchain;
    });

    checks = forSystems (system: {
      inherit (blood.${system}) ghfs;
      mount-auth = import ./nix/test-mount-auth.nix {pkgs = nixpkgs.legacyPackages.${system};};
    });

    devShells = forSystems (system: let
      pkgs = nixpkgs.legacyPackages.${system};
      inherit (blood.${system}) compiler libraries toolchain;
      # An unprivileged FUSE client needs the host's setuid helper.
      fuseHelper = pkgs.writeShellScriptBin "fusermount3" ''
        for helper in /run/wrappers/bin/fusermount3 /usr/bin/fusermount3 /bin/fusermount3; do
          if [ -x "$helper" ] && [ -u "$helper" ]; then
            exec "$helper" "$@"
          fi
        done
        exec ${lib.getExe' pkgs.fuse3 "fusermount3"} "$@"
      '';
    in {
      default = pkgs.mkShell {
        BLOOD_CC = compiler;
        packages =
          [toolchain pkgs.clang pkgs.python3 pkgs.git pkgs.ripgrep]
          ++ lib.optional pkgs.stdenv.isLinux pkgs.pkg-config;
        buildInputs = libraries;
        shellHook = lib.optionalString pkgs.stdenv.isLinux ''
          export PATH="${fuseHelper}/bin:$PATH"
        '';
      };
    });

    homeManagerModules.default = {
      pkgs,
      lib,
      ...
    }: {
      imports = [./nix/hm-module.nix];
      services.ghfs.package = lib.mkDefault self.packages.${pkgs.stdenv.hostPlatform.system}.default;
    };

    nixosModules.default = {
      pkgs,
      lib,
      ...
    }: {
      imports = [./nix/nixos-module.nix];
      services.ghfs.package = lib.mkDefault self.packages.${pkgs.stdenv.hostPlatform.system}.default;
    };
  };
}

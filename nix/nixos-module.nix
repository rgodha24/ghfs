{
  config,
  lib,
  pkgs,
  ...
}: let
  cfg = config.services.ghfs;
  launcher = import ./mount.nix {
    inherit pkgs;
    inherit (cfg) package ghPackage;
  };
  variables =
    lib.optionalAttrs (cfg.mountPoint != null) {GHFS_MOUNT_POINT = cfg.mountPoint;}
    // lib.optionalAttrs (cfg.cacheDir != null) {GHFS_CACHE_DIR = cfg.cacheDir;}
    // lib.optionalAttrs cfg.noRest {GHFS_NO_REST = "1";};
in {
  options.services.ghfs = {
    enable = lib.mkEnableOption "ghfs system daemon";

    user = lib.mkOption {
      type = lib.types.str;
      default = "root";
      description = "Owner of the private mount and cache. This user must be able to mount on the target.";
    };

    mountPoint = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Mount directory. Leave unset to use the platform default.";
    };

    cacheDir = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Private cache parent shared with the user's ghfs commands.";
    };

    noRest = lib.mkEnableOption "Git metadata without any GitHub REST requests for the mount";

    ghPackage = lib.mkPackageOption pkgs "gh" {
      nullable = true;
      extraDescription = "Look up the GitHub login once at mount startup. Set to null to skip login discovery.";
    };

    package = lib.mkOption {
      type = lib.types.package;
      description = "The ghfs package to use";
    };
  };

  config = lib.mkIf cfg.enable {
    systemd.services.ghfs = {
      description = "GHFS GitHub Filesystem";
      wantedBy = ["multi-user.target"];
      after = ["network-online.target"];
      wants = ["network-online.target"];

      # systemd expands percent specifiers even inside a quoted Environment=.
      environment =
        lib.mapAttrs (_: lib.replaceStrings ["%"] ["%%"]) (variables
          // {
            HOME = config.users.users.${cfg.user}.home;
          })
        // {
          PATH = lib.mkForce "/run/wrappers/bin:${lib.makeBinPath [cfg.package pkgs.fuse3]}:/usr/bin:/bin:/usr/sbin:/sbin";
        };
      serviceConfig = {
        User = cfg.user;
        ExecStart = "${launcher} mount";
        Restart = "on-failure";
        RestartSec = 5;
      };
    };

    environment.systemPackages = [cfg.package];
  };
}

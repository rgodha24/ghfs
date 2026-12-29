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
  sessionVariables =
    lib.optionalAttrs (cfg.mountPoint != null) {GHFS_MOUNT_POINT = cfg.mountPoint;}
    // lib.optionalAttrs (cfg.cacheDir != null) {GHFS_CACHE_DIR = cfg.cacheDir;}
    // lib.optionalAttrs cfg.noRest {GHFS_NO_REST = "1";};
  # launchd and systemd may start before the user's shell has set XDG paths.
  variables =
    sessionVariables
    // lib.optionalAttrs (cfg.cacheDir == null && (config.xdg.enable or false)) {
      XDG_CACHE_HOME = config.xdg.cacheHome;
    }
    // lib.optionalAttrs (cfg.ghPackage != null && (config.xdg.enable or false)) {
      XDG_CONFIG_HOME = config.xdg.configHome;
    };
  # Home Manager writes these values directly after Environment=. Quote
  # the whole assignment so spaces survive and escape systemd specifiers.
  unitVariable = name: value:
    builtins.toJSON (lib.replaceStrings ["%"] ["%%"] "${name}=${value}");
in {
  options.services.ghfs = {
    enable = lib.mkEnableOption "ghfs GitHub filesystem daemon";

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

    noRest = lib.mkEnableOption "Git metadata without any GitHub REST requests for the mount and shell";

    ghPackage = lib.mkPackageOption pkgs "gh" {
      nullable = true;
      extraDescription = "Look up the GitHub login once at mount startup. Set to null to skip login discovery.";
    };

    package = lib.mkOption {
      type = lib.types.package;
      description = "The ghfs package to use";
    };
  };

  config = lib.mkIf cfg.enable (lib.mkMerge [
    {
      home.packages = [cfg.package];
      home.sessionVariables = sessionVariables;
    }

    (lib.mkIf pkgs.stdenv.isLinux {
      systemd.user.services.ghfs = {
        Unit = {
          Description = "GHFS GitHub Filesystem";
          After = ["network-online.target"];
          Wants = ["network-online.target"];
        };
        Service = {
          ExecStart = "${launcher} mount";
          Restart = "on-failure";
          RestartSec = 5;
          Environment =
            lib.mapAttrsToList unitVariable variables
            ++ [
              "PATH=/run/wrappers/bin:${cfg.package}/bin:/usr/bin:/bin:${lib.makeBinPath [pkgs.fuse3]}:/usr/sbin:/sbin"
            ];
        };
        Install = {
          WantedBy = ["default.target"];
        };
      };
    })

    (lib.mkIf pkgs.stdenv.isDarwin {
      launchd.agents.ghfs = {
        enable = true;
        config = {
          Label = "com.ghfs.daemon";
          ProgramArguments = ["${launcher}" "mount"];
          RunAtLoad = true;
          KeepAlive = true;
          StandardOutPath = "${config.home.homeDirectory}/Library/Logs/ghfs.log";
          StandardErrorPath = "${config.home.homeDirectory}/Library/Logs/ghfs.err.log";
          EnvironmentVariables =
            variables
            // {
              PATH = "${cfg.package}/bin:/usr/bin:/bin:/usr/sbin:/sbin";
            };
        };
      };
    })
  ]);
}

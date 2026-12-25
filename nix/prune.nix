# The rules for each repository that a client may ask to prune, and what the
# service needs for that.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.tsrestic;
  prunes = lib.attrValues cfg.prune;

  pruneOptions.options = {
    tailnet = lib.mkOption {
      type = lib.types.str;
      example = "home";
      description = "Tailnet in settings that the store belongs to.";
    };
    store = lib.mkOption {
      type = lib.types.str;
      example = "disk";
      description = ''
        Store of the repository. One on disk has to be on ZFS, with a snapshot
        each day: without a recent one, prune does nothing and fails.
      '';
    };
    repo = lib.mkOption {
      type = lib.types.str;
      example = "web";
      description = "Name of the repository in the store.";
    };
    keep =
      lib.genAttrs [ "hourly" "daily" "weekly" "monthly" "yearly" ] (
        period:
        lib.mkOption {
          type = lib.types.nullOr lib.types.ints.positive;
          default = null;
          description = "Number of ${period} snapshots to keep.";
        }
      )
      //
        lib.genAttrs
          [
            "within"
            "within-hourly"
            "within-daily"
            "within-weekly"
            "within-monthly"
            "within-yearly"
          ]
          (
            rule:
            lib.mkOption {
              type = lib.types.nullOr (lib.types.strMatching "([0-9]+[ymdh])+");
              default = null;
              example = "14d";
              description = "Duration for `restic forget --keep-${rule}`.";
            }
          );
    readParts = lib.mkOption {
      type = lib.types.ints.positive;
      default = 1;
      description = "Number of weeks over which to read all data, for a cloud where that is slow.";
    };
  };

  storeOf = p: (cfg.settings.tailnets.${p.tailnet} or { }).stores.${p.store} or { };
  keepOf = p: lib.filterAttrs (_: value: value != null) p.keep;
  onDisk = lib.any (p: storeOf p ? path) prunes;
in
{
  options.services.tsrestic.prune = lib.mkOption {
    type = lib.types.attrsOf (lib.types.submodule pruneOptions);
    default = { };
    example = lib.literalExpression ''
      {
        web = {
          tailnet = "home";
          store = "disk";
          repo = "web";
          keep = { hourly = 24; daily = 7; within = "14d"; };
        };
      }
    '';
    description = ''
      Repositories to prune when a client asks for it with `tsrestic prune`. One
      that is not here is never pruned. The client needs a grant with the action
      `prune`, and sends the password: none is kept on this machine.
    '';
  };

  config = lib.mkIf cfg.enable {
    assertions = lib.concatLists (
      lib.mapAttrsToList (name: p: [
        {
          assertion = storeOf p ? path || storeOf p ? rclone;
          message = "services.tsrestic.prune.${name} names a store that settings.tailnets does not have.";
        }
        {
          assertion = keepOf p != { };
          message = "services.tsrestic.prune.${name}.keep has no rule.";
        }
      ]) cfg.prune
    );

    services.tsrestic.settings = lib.mkMerge (
      map (p: {
        tailnets.${p.tailnet}.stores.${p.store}.prune.${p.repo} = {
          keep = lib.mapAttrsToList (rule: value: "--keep-${rule}=${toString value}") (keepOf p);
          read_parts = p.readParts;
        };
      }) prunes
    );

    systemd.services.tsrestic = lib.mkIf (prunes != [ ]) {
      path = [ pkgs.restic ] ++ lib.optional onDisk config.boot.zfs.package;
      environment.RESTIC_CACHE_DIR = "/var/cache/tsrestic/restic";
      serviceConfig = lib.mkIf onDisk {
        BindPaths = "-/dev/zfs";
        DeviceAllow = "/dev/zfs rw";
      };
    };
  };
}

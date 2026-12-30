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
          type = lib.types.nullOr (lib.types.ints.between 1 99999);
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
              type = lib.types.nullOr (
                lib.types.addCheck
                  (lib.types.strMatching "([0-9]{1,5}y)?([0-9]{1,5}m)?([0-9]{1,5}d)?([0-9]{1,5}h)?")
                  (rule: rule != "")
              );
              default = null;
              example = "14d";
              description =
                "Duration for `restic forget --keep-${rule}`, as in `1y5m7d2h`."
                +
                  lib.optionalString (rule == "within")
                    " Required, and at least 7 days: the other rules alone let a client push out good snapshots with new ones.";
            }
          );
  };

  storeOf = p: (cfg.settings.tailnets.${p.tailnet} or { }).stores.${p.store} or { };
  keepOf = p: lib.filterAttrs (_: value: value != null) p.keep;
  # The shortest month is longer, so nobody has to know how long one is.
  aWeek =
    within:
    let
      units = map (n: if n == null then 0 else lib.toIntBase10 n) (
        builtins.match "(([0-9]+)y)?(([0-9]+)m)?(([0-9]+)d)?(([0-9]+)h)?" within
      );
      unit = lib.elemAt units;
    in
    unit 1 > 0 || unit 3 > 0 || unit 5 * 24 + unit 7 >= 7 * 24;
  # Of the merged settings, which may have rules that are not from cfg.prune.
  pruned =
    lib.filter
      (
        store:
        !lib.elem (store.prune or null) [
          null
          { }
        ]
      )
      (
        lib.concatMap (tailnet: lib.attrValues (tailnet.stores or { })) (
          lib.attrValues (cfg.settings.tailnets or { })
        )
      );
  onDisk = lib.any (store: store ? path) pruned;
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
      Repositories to prune when a client asks for it with `tsrestic prune`. A rule
      in `settings` counts too: only a repository that is in neither is never
      pruned. The client needs a grant with the action `prune`, and sends the
      password: none is kept on this machine. The cache in /var/cache/tsrestic
      grows with what clients store: give it a file system or a quota of its own
      if you do not trust them.
    '';
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = lib.allUnique (
          map (p: [
            p.tailnet
            p.store
            p.repo
          ]) prunes
        );
        message = "services.tsrestic.prune names a repository twice.";
      }
    ]
    ++ lib.concatLists (
      lib.mapAttrsToList (name: p: [
        {
          assertion = storeOf p ? path || storeOf p ? rclone;
          message = "services.tsrestic.prune.${name} names a store that settings.tailnets does not have.";
        }
        {
          assertion = p.keep.within != null && aWeek p.keep.within;
          message = "services.tsrestic.prune.${name}.keep.within is not at least 7 days.";
        }
      ]) cfg.prune
    );

    services.tsrestic.settings = lib.mkMerge (
      map (p: {
        tailnets.${p.tailnet}.stores.${p.store}.prune.${p.repo} = {
          keep = lib.mapAttrsToList (rule: value: "--keep-${rule}=${toString value}") (keepOf p);
        };
      }) prunes
    );

    systemd.services.tsrestic = lib.mkIf (pruned != [ ]) {
      path = [ pkgs.restic ] ++ lib.optional onDisk config.boot.zfs.package;
      environment.RESTIC_CACHE_DIR = "/var/cache/tsrestic/restic";
      serviceConfig = lib.mkIf onDisk {
        BindPaths = "-/dev/zfs";
        DeviceAllow = "/dev/zfs rw";
      };
    };
  };
}

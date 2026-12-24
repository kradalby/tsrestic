# A unit and a timer for each repository to prune.
{
  config,
  lib,
  pkgs,
  utils,
  ...
}:
let
  cfg = config.services.tsrestic;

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
    passwordFile = lib.mkOption {
      type = lib.types.pathWith { inStore = false; };
      example = "/run/agenix/restic-web";
      description = "Password of the repository. systemd reads it as root.";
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
    startAt = lib.mkOption {
      type = lib.types.str;
      default = "weekly";
      example = "Sat 03:00";
      description = ''
        When to start, as in {manpage}`systemd.time(7)`, up to six hours later.
        No more than once in three days, or systemd refuses the start.
      '';
    };
  };

  storeOf = p: (cfg.settings.tailnets.${p.tailnet} or { }).stores.${p.store} or null;

  mkPrune =
    name: p:
    let
      unit = "tsrestic-prune-${name}";
      unfinished = "/var/lib/${unit}/unfinished";
      storePath = (storeOf p).path or null;
      onDisk = storePath != null;
      repoPath = "${storePath}/${p.repo}";
      labels = ''{tailnet="${p.tailnet}",store="${p.store}",repo="${p.repo}"}'';
    in
    {
      services.${unit} = {
        description = "Verify and prune ${p.store}/${p.repo} of tailnet ${p.tailnet}";
        after = [ "tsrestic.service" ];
        wants = [ "tsrestic.service" ];
        inherit (p) startAt;
        # A deploy must not stop a prune.
        restartIfChanged = false;
        path = [ pkgs.restic ] ++ lib.optional onDisk config.boot.zfs.package;
        environment = {
          RESTIC_CACHE_DIR = "/var/cache/${unit}";
          TMPDIR = "/var/cache/${unit}";
        };

        # One more try and no third: two runs of TimeoutStartSec fit in the
        # interval, and the next week does not.
        startLimitBurst = 2;
        startLimitIntervalSec = 3 * 24 * 60 * 60;

        # For the timer below. The run that it starts leaves no file, or a prune
        # that takes the machine down would do so after each boot.
        preStart = "rm ${unfinished} 2>/dev/null || touch ${unfinished}";

        serviceConfig = {
          Type = "oneshot";
          ExecStart = utils.escapeSystemdExecArgs (
            [
              (lib.getExe cfg.package)
              "prune"
              "--tailnet=${p.tailnet}"
              "--password-file=/run/credentials/${unit}.service/password"
              "--read-parts=${toString p.readParts}"
            ]
            ++ lib.optional onDisk "--undo-path=${repoPath}"
            ++ [ "${p.store}/${p.repo}" ]
            ++ lib.mapAttrsToList (rule: value: "--keep-${rule}=${toString value}") (keepOf p)
          );
          # "+", because only root may write there.
          ExecStopPost =
            "+"
            + pkgs.writeShellScript "${unit}-result" (
              ''
                set -eu
                rm -f ${unfinished}
              ''
              + lib.optionalString (cfg.textfileDirectory != null) ''
                file=${lib.escapeShellArg "${cfg.textfileDirectory}/${unit}.prom"}
                tmp=$(mktemp "$file.XXXXXX")
                success=0
                [ "$SERVICE_RESULT" != success ] || success=1
                cat >"$tmp" <<EOF
                # TYPE tsrestic_prune_success gauge
                tsrestic_prune_success${labels} $success
                # TYPE tsrestic_prune_last_run_timestamp_seconds gauge
                tsrestic_prune_last_run_timestamp_seconds${labels} $(date +%s)
                EOF
                chmod 0644 "$tmp"
                mv "$tmp" "$file"
              ''
            );
          LoadCredential = "password:${p.passwordFile}";
          Restart = "on-failure";
          # A killed restic leaves a lock that keeps clients out, and prune
          # removes it once it is 35 minutes old.
          RestartSec = "40min";
          TimeoutStartSec = "24h";
          KillMode = "mixed";
          # restic gets 30 seconds to remove its lock.
          TimeoutStopSec = 90;

          DynamicUser = true;
          # Opens the socket of the server. The files of the repositories are
          # for user restic only.
          SupplementaryGroups = [ "restic" ];
          CacheDirectory = unit;
          CacheDirectoryMode = "0700";
          StateDirectory = unit;
          StateDirectoryMode = "0700";
          UMask = "0077";

          # The server does all of the network.
          PrivateNetwork = true;
          RestrictAddressFamilies = "AF_UNIX";
          CapabilityBoundingSet = "";
          LockPersonality = true;
          MemoryDenyWriteExecute = true;
          PrivateDevices = true;
          PrivateIPC = true;
          # ZFS shows no dataset to another user namespace.
          PrivateUsers = !onDisk;
          ProcSubset = "pid";
          ProtectClock = true;
          ProtectControlGroups = true;
          ProtectHome = true;
          ProtectHostname = true;
          ProtectKernelLogs = true;
          ProtectKernelModules = true;
          ProtectKernelTunables = true;
          ProtectProc = "invisible";
          RestrictNamespaces = true;
          RestrictRealtime = true;
          SystemCallArchitectures = "native";
          SystemCallErrorNumber = "EPERM";
          SystemCallFilter = [
            "@system-service"
            "~@privileged"
          ];
        }
        // lib.optionalAttrs onDisk {
          # zfs finds the dataset by the directory of the repository, which only
          # user restic can reach in the real store. This hides the others, too.
          TemporaryFileSystem = "${storePath}:ro";
          # "-", because without the namespace ExecStopPost could not run either.
          BindReadOnlyPaths = "-${repoPath}";
          BindPaths = "-/dev/zfs";
          DeviceAllow = "/dev/zfs rw";
        };
      };

      timers.${unit}.timerConfig = {
        Persistent = true;
        RandomizedDelaySec = "6h";
      };

      # After a power loss there is the same lock, and nothing left of Restart.
      timers."${unit}-resume" = {
        description = "Prune ${p.store}/${p.repo} again if the machine went down during it";
        wantedBy = [ "timers.target" ];
        unitConfig.ConditionPathExists = unfinished;
        timerConfig = {
          OnBootSec = "40min";
          Unit = "${unit}.service";
        };
      };
    };

  keepOf = p: lib.filterAttrs (_: value: value != null) p.keep;
in
{
  options.services.tsrestic = {
    prune = lib.mkOption {
      type = lib.types.attrsOf (lib.types.submodule pruneOptions);
      default = { };
      example = lib.literalExpression ''
        {
          web = {
            tailnet = "home";
            store = "disk";
            repo = "web";
            passwordFile = "/run/agenix/restic-web";
            keep = { hourly = 24; daily = 7; within = "14d"; };
          };
        }
      '';
      description = ''
        Repositories to prune, each in a unit `tsrestic-prune-<name>` of its own.
        One that is not here is never pruned.

        A failed run starts once more after 40 minutes. If that fails too, the
        unit is failed until the next week, and a start by hand needs
        `systemctl reset-failed` first.
      '';
    };

    textfileDirectory = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      example = "/var/lib/prometheus-node-exporter-textfile";
      description = "Directory of node_exporter's textfile collector, for the result of each prune.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = lib.concatLists (
      lib.mapAttrsToList (name: p: [
        {
          assertion = storeOf p != null;
          message = "services.tsrestic.prune.${name} names a store that settings.tailnets does not have.";
        }
        {
          assertion = keepOf p != { };
          message = "services.tsrestic.prune.${name}.keep has no rule.";
        }
      ]) cfg.prune
    );

    systemd = lib.mkMerge (lib.mapAttrsToList mkPrune cfg.prune);
  };
}

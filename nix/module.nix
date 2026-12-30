# callApp builds the package on the host's pkgs with the flake's pinned Go.
{ callApp }:
{
  config,
  lib,
  pkgs,
  utils,
  ...
}:
let
  cfg = config.services.tsrestic;

  tailnets = cfg.settings.tailnets or { };
  storePaths = lib.concatMap (t: lib.catAttrs "path" (lib.attrValues (t.stores or { }))) (
    lib.attrValues tailnets
  );

  # As config.ValidName, or the service would not start.
  validName =
    name:
    builtins.match "[a-z0-9][a-z0-9._-]{0,127}" name != null
    && !lib.elem name [
      "config"
      "data"
      "index"
      "keys"
      "locks"
      "snapshots"
      "metrics"
      "debug"
    ];
  # Null is no rules, as for the server.
  rulesOf = store: if store.prune or null == null then { } else store.prune;
  names =
    lib.attrNames tailnets
    ++ lib.concatMap (
      t:
      lib.concatLists (
        lib.mapAttrsToList (store: s: [ store ] ++ lib.attrNames (rulesOf s)) (t.stores or { })
      )
    ) (lib.attrValues tailnets);

  credentials = "/run/credentials/tsrestic.service";
  settings = lib.recursiveUpdate cfg.settings {
    login_token_files = lib.mapAttrs (
      section: _: "${credentials}/jotta-${section}"
    ) cfg.loginTokenFiles;
    tailnets = lib.mapAttrs (tailnet: _: {
      auth_key_file = "${credentials}/tskey-${tailnet}";
    }) cfg.authKeyFiles;
  };
in
{
  imports = [ ./prune.nix ];

  options.services.tsrestic = {
    enable = lib.mkEnableOption "tsrestic, append-only restic repositories over Tailscale";

    package = lib.mkOption {
      type = lib.types.package;
      default = callApp pkgs;
      defaultText = lib.literalMD "tsrestic built on the host's nixpkgs with the flake's pinned Go";
      description = "tsrestic package to use.";
    };

    settings = lib.mkOption {
      inherit (pkgs.formats.json { }) type;
      default = { };
      example = lib.literalExpression ''
        {
          rclone_config = "/var/lib/tsrestic/rclone.conf";
          tailnets.home = {
            hostname = "restic";
            cap = "example.com/cap/tsrestic";
            stores = {
              disk.path = "/storage/restic";
              jotta.rclone = "Jotta:";
            };
          };
        }
      '';
      description = ''
        The configuration. A grant names a repository `<store>/<repo>`, and it is
        served as `http://<hostname>/<store>/<repo>/`.

        `prune_https` of a tailnet is on by default: a client may then ask for a
        prune over https only. Turn it off where the control server gives no
        certificates.

        A store on disk needs an empty file `.tsrestic` in its directory, which
        belongs to user restic. Make both by hand once the disk is mounted, and
        never with tmpfiles: the file is how the service tells the disk from an
        empty mount point.

        Keep rclone_config in /var/lib/tsrestic: rclone writes logins to it. With
        loginTokenFiles nobody has to make it.
      '';
    };

    authKeyFiles = lib.mkOption {
      type = lib.types.attrsOf (lib.types.pathWith { inStore = false; });
      default = { };
      example = {
        home = "/run/agenix/tsrestic-home-tskey";
      };
      description = "Tailscale auth key for each tailnet. systemd reads them as root.";
    };

    loginTokenFiles = lib.mkOption {
      type = lib.types.attrsOf (lib.types.pathWith { inStore = false; });
      default = { };
      example = {
        Jotta = "/run/agenix/tsrestic-jotta";
      };
      description = ''
        Personal login token of Jottacloud for each section, which is the part of
        a store's `rclone` before the colon. A token works once. The login that it
        gives is kept in rclone_config, and only another token replaces it.
        systemd reads them as root.
      '';
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = lib.all (tailnet: tailnets ? ${tailnet}) (lib.attrNames cfg.authKeyFiles);
        message = "services.tsrestic.authKeyFiles names a tailnet that settings.tailnets does not have.";
      }
      {
        # The unit can write nowhere else.
        assertion =
          let
            dir = "${cfg.settings.state_dir or "/var/lib/tsrestic"}/";
          in
          lib.hasPrefix "/var/lib/tsrestic/" dir && !lib.hasInfix "/../" dir;
        message = "services.tsrestic.settings.state_dir is not in /var/lib/tsrestic.";
      }
      {
        assertion = lib.all validName names;
        message = "services.tsrestic has a tailnet, store or repository whose name is not lower case, or reserved: ${
          toString (lib.filter (name: !validName name) names)
        }";
      }
    ];

    # The same user as the rest-server module, which declares it only while it
    # is enabled: either server can then read what the other one stored.
    users.users.restic = {
      group = "restic";
      uid = config.ids.uids.restic;
    };
    users.groups.restic.gid = config.ids.gids.restic;

    systemd.services.tsrestic = {
      description = "Append-only restic repositories over Tailscale";
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      # Wants, so that a disk that is gone does not take the other stores down.
      # Its own answers 503.
      unitConfig.WantsMountsFor = storePaths;
      # One process joins tailnets of several owners, and the log of one is not
      # for the others' Tailscale account.
      environment.TS_NO_LOGS_NO_SUPPORT = lib.mkDefault "true";
      # TODO(gvisor-patches): RACK is TCP's loss detection by time. Tailscale turns
      # it off, and without the patches of package.nix it stalls after packet loss.
      environment.TS_NETSTACK_ENABLE_RACK = lib.mkIf (cfg.package.gvisorPatched or false) (
        lib.mkDefault "true"
      );
      # Uploads for a cloud wait there, and /tmp may be in memory.
      environment.TMPDIR = "/var/cache/tsrestic";
      # Below MemoryMax, so that Go collects before the kernel kills. Files that are
      # not on the disk yet count there too, and Go does not see them. The restic of
      # a prune does not get it.
      environment.GOMEMLIMIT = lib.mkDefault "800MiB";

      serviceConfig = {
        # 1G is for the connections that serve/limit.go allows. The rest is for the
        # restic of a prune, which needs more the more blobs a repository has.
        MemoryMax = lib.mkDefault "3G";
        ExecStart = utils.escapeSystemdExecArgs [
          (lib.getExe cfg.package)
          "serve"
          "--config"
          (pkgs.writeText "tsrestic.hujson" (builtins.toJSON settings))
        ];
        LoadCredential =
          lib.mapAttrsToList (tailnet: path: "tskey-${tailnet}:${path}") cfg.authKeyFiles
          ++ lib.mapAttrsToList (section: path: "jotta-${section}:${path}") cfg.loginTokenFiles;
        User = "restic";
        Group = "restic";
        StateDirectory = "tsrestic";
        StateDirectoryMode = "0700";
        CacheDirectory = "tsrestic";
        CacheDirectoryMode = "0700";
        # Has the socket of a prune, which opens a repository without a grant.
        RuntimeDirectory = "tsrestic";
        RuntimeDirectoryMode = "0700";
        UMask = "0077";
        Restart = "always";
        RestartSec = 5;
        # A restic that grew too big must not take the server down.
        OOMPolicy = "continue";
        # The password of a prune is in memory, and must not reach a disk.
        LimitCORE = 0;
        MemorySwapMax = 0;
        KillMode = "mixed";
        # The server gives running requests a minute, and restic half of one to
        # remove its lock.
        TimeoutStopSec = 90;

        # "-", because one missing store must not stop the others.
        ReadWritePaths = map (p: "-${p}") storePaths;
        AmbientCapabilities = "";
        CapabilityBoundingSet = "";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_NETLINK"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        SystemCallFilter = "@system-service";
      };
    };
  };
}

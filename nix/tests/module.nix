# What evaluation alone can tell of the module: what it refuses, and what the
# service gets. It builds the configuration that the module writes, for the Go
# tests to load.
{
  nixpkgs,
  pkgs,
  module,
  package,
}:
let
  inherit (pkgs) lib;

  eval =
    tsrestic:
    (nixpkgs.lib.nixosSystem {
      modules = [
        module
        {
          nixpkgs.pkgs = pkgs;
          services.tsrestic = {
            enable = true;
            package = pkgs.hello;
          }
          // tsrestic;
        }
      ];
    }).config;

  tailnet = store: {
    hostname = "n";
    cap = "c";
    stores.s = store;
  };
  complaints =
    tsrestic:
    map (a: a.message) (
      lib.filter (a: !a.assertion && lib.hasInfix "tsrestic" a.message) (eval tsrestic).assertions
    );
  refusals =
    prune:
    complaints {
      settings.tailnets.n = tailnet { path = "/s"; };
      inherit prune;
    };
  web = keep: {
    tailnet = "n";
    store = "s";
    repo = "web";
    inherit keep;
  };

  # A type throws where an assertion would only tell.
  throws =
    keep:
    !(builtins.tryEval (
      builtins.deepSeq
        (eval {
          settings.tailnets.n = tailnet { path = "/s"; };
          prune.a = web (keep // { within = "7d"; });
        }).services.tsrestic.settings
        null
    )).success;
  badName = name: [
    "services.tsrestic has a tailnet, store or repository whose name is not lower case, or reserved: ${name}"
  ];

  # All that the options let through.
  widest = eval {
    settings.tailnets.n = tailnet { path = "/s"; };
    prune.a = web (
      lib.genAttrs [ "hourly" "daily" "weekly" "monthly" "yearly" ] (_: 99999)
      // lib.genAttrs (map (period: "within-${period}") [
        "hourly"
        "daily"
        "weekly"
        "monthly"
        "yearly"
      ]) (_: "99999y99999m99999d99999h")
      // {
        within = "0007d";
      }
    );
  };
  start = widest.systemd.services.tsrestic.serviceConfig.ExecStart;
  written = lib.addContextFrom start (
    lib.head (builtins.match ".*(/nix/store/[^/]*-tsrestic.hujson).*" start)
  );

  service = store: (eval { settings.tailnets.n = tailnet store; }).systemd.services.tsrestic;
  has = service: name: lib.any (p: lib.getName p == name) service.path;
  rules.web.keep = [ "--keep-within=7d" ];
  tooShort =
    keep:
    refusals { a = web keep; } == [
      "services.tsrestic.prune.a.keep.within is not at least 7 days."
    ];
  disk = service {
    path = "/s";
    prune = rules;
  };
  cloud = service {
    rclone = "J:";
    prune = rules;
  };
  noRules = [
    { path = "/s"; }
    {
      path = "/s";
      prune = null;
    }
  ];

  rack =
    package:
    (eval { inherit package; }).systemd.services.tsrestic.environment.TS_NETSTACK_ENABLE_RACK or null;

  results = {
    rack = rack package == "true" && rack (package.override { }) == "true" && rack pkgs.hello == null;
    accepted =
      lib.all
        (
          within:
          refusals {
            a = web {
              inherit within;
              daily = 7;
            };
          } == [ ]
        )
        [
          "7d"
          "168h"
          "6d24h"
          "1m"
          "1y"
          "0014d"
        ];
    refused = lib.all tooShort [
      { daily = 7; }
      { within-daily = "14d"; }
      { within = "0d"; }
      { within = "6d23h"; }
    ];
    typed = lib.all throws [
      { within-daily = ""; }
      { daily = 0; }
      { daily = 100000; }
    ];
    names =
      refusals {
        a = web { within = "7d"; } // {
          repo = "Web";
        };
      } == badName "Web"
      &&
        refusals {
          a = web { within = "7d"; } // {
            repo = "data";
          };
        } == badName "data"
      &&
        complaints {
          settings.tailnets.n = (tailnet { }) // {
            stores.S.path = "/s";
          };
        } == badName "S";
    state =
      let
        of =
          state_dir:
          complaints {
            settings = {
              inherit state_dir;
              tailnets.n = tailnet { path = "/s"; };
            };
          };
        refused = [ "services.tsrestic.settings.state_dir is not in /var/lib/tsrestic." ];
      in
      of "/var/lib/tsrestic/sub" == [ ]
      && lib.all (dir: of dir == refused) [
        "/srv/state"
        "/var/lib/tsrestic-other"
        "/var/lib/tsrestic/../other"
      ];
    twice =
      refusals {
        a = web { within = "30d"; };
        b = web { within = "7d"; };
      } == [ "services.tsrestic.prune names a repository twice." ];
    disk =
      has disk "restic"
      && has disk "zfs"
      && disk.serviceConfig.DeviceAllow == "/dev/zfs rw"
      && disk.serviceConfig.BindPaths == "-/dev/zfs"
      && disk.environment ? RESTIC_CACHE_DIR;
    cloud =
      has cloud "restic"
      && !has cloud "zfs"
      && !(cloud.serviceConfig ? DeviceAllow)
      && cloud.environment ? RESTIC_CACHE_DIR;
    none = lib.all (
      store:
      complaints { settings.tailnets.n = tailnet store; } == [ ]
      && !has (service store) "restic"
      && !((service store).environment ? RESTIC_CACHE_DIR)
    ) noRules;
  };
  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) results);
in
assert lib.assertMsg (failed == [ ]) "nix/tests/module.nix: ${toString failed}";
pkgs.runCommand "tsrestic-module.hujson" { } "cp ${written} $out"

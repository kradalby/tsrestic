# What evaluation alone can tell of the module: what it refuses, and what the
# service gets.
{
  nixpkgs,
  pkgs,
  module,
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
  refusals =
    prune:
    map (a: a.message) (
      lib.filter (a: !a.assertion && lib.hasInfix "tsrestic" a.message)
        (eval {
          settings.tailnets.n = tailnet { path = "/s"; };
          inherit prune;
        }).assertions
    );
  web = keep: {
    tailnet = "n";
    store = "s";
    repo = "web";
    inherit keep;
  };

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
  none = service { path = "/s"; };

  results = {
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
      { within = ""; }
      { within = "0d"; }
      { within = "6d23h"; }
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
      && disk.environment ? RESTIC_CACHE_DIR;
    cloud =
      has cloud "restic"
      && !has cloud "zfs"
      && !(cloud.serviceConfig ? DeviceAllow)
      && cloud.environment ? RESTIC_CACHE_DIR;
    none = !has none "restic" && !(none.environment ? RESTIC_CACHE_DIR);
  };
  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) results);
in
assert lib.assertMsg (failed == [ ]) "nix/tests/module.nix: ${toString failed}";
pkgs.emptyFile

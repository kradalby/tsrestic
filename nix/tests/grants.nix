# What a policy means: real control planes, real clients and real restic. The
# rules in all their variants are in the Go tests, with a fake WhoIs.
args:
let
  common = import ./common.nix args;
  domain = "alpha.example";
  acmePort = 14000;
in
{
  name = "tsrestic-grants";

  nodes = {
    # Gives certificates, from an ACME server of its own that takes every answer
    # to a challenge. beta gives none.
    alpha =
      { lib, pkgs, ... }:
      let
        certs = "${pkgs.path}/nixos/tests/common/acme/server";
        key = {
          id = "headscale";
          algorithm = "hmac-sha256";
          secret = "aGVhZHNjYWxlLXRlc3QtdHNpZy1rZXktMzItYnl0ZXM=";
        };
        # The client of Tailscale takes the address of the order from the answer
        # to a finalize, and pebble does not send it.
        pebble = pkgs.pebble.overrideAttrs (old: {
          postPatch = (old.postPatch or "") + ''
            substituteInPlace wfe/wfe.go --replace-fail \
              'Processing finalization", orderID)' \
              'Processing finalization", orderID)
              response.Header().Set("Location", wfe.relativeEndpoint(request, orderPath+orderID))'
          '';
        });
      in
      {
        imports = [ common.tailnet ];

        services.headscale.settings.dns = {
          base_domain = domain;
          certificates.enabled = true;
          challenge = {
            propagation_timeout = "0s";
            provider = {
              name = "rfc2136";
              server = "127.0.0.1:5353";
              key_name = "${key.id}.";
              key_alg = "${key.algorithm}.";
              key = key.secret;
            };
          };
        };

        services.knot = {
          enable = true;
          settings = {
            server.listen = [ "127.0.0.1@5353" ];
            key = [ key ];
            acl.update = {
              key = key.id;
              action = "update";
            };
            zone.${domain} = {
              acl = [ "update" ];
              storage = pkgs.writeTextDir "zone" ''
                @ SOA ns.${domain}. noc.${domain}. 1 86400 7200 3600000 172800
                @ NS ns
                ns A 127.0.0.1
              '';
              file = "zone";
              zonefile-sync = -1;
              zonefile-load = "difference";
            };
          };
        };

        systemd.services.pebble = {
          wantedBy = [ "multi-user.target" ];
          environment.PEBBLE_VA_ALWAYS_VALID = "1";
          serviceConfig.ExecStart = "${lib.getExe pebble} -config ${
            pkgs.writeText "pebble.json" (
              builtins.toJSON {
                pebble = {
                  listenAddress = "0.0.0.0:${toString acmePort}";
                  managementListenAddress = "127.0.0.1:15000";
                  certificate = "${certs}/acme.test.cert.pem";
                  privateKey = "${certs}/acme.test.key.pem";
                };
              }
            )
          }";
        };
        networking.firewall.allowedTCPPorts = [ acmePort ];
      };
    reader = common.client;
    beta = common.tailnet;

    server =
      { nodes, pkgs, ... }:
      {
        imports = [
          (common.server [
            "alpha"
            "beta"
          ])
        ];
        services.tsrestic = {
          settings.tailnets.alpha.ops = true;
          prune =
            let
              rules = tailnet: repo: {
                inherit tailnet repo;
                store = "disk";
                keep.within = "1h";
              };
            in
            {
              web = rules "alpha" "web";
              db = rules "alpha" "db";
              beta = rules "beta" "web";
            };
        };

        # The real one is in service.nix.
        boot.zfs.package = pkgs.writeShellScriptBin "zfs" ''
          case "$*" in
            *creation*) date +%s ;;
            *) echo tank ;;
          esac
        '';

        systemd.services.tsrestic.environment = {
          TS_DEBUG_ACME_DIRECTORY_URL = "https://acme.test:${toString acmePort}/dir";
          SSL_CERT_FILE = "${pkgs.path}/nixos/tests/common/acme/server/ca.cert.pem";
        };
        networking.hosts.${nodes.alpha.networking.primaryIPAddress} = [ "acme.test" ];
      };
  };

  testScript =
    common.script
    + ''
      SECURE = "https://restic.${domain}"
    ''
    + builtins.readFile ./grants.py;
}

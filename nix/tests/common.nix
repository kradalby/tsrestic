# What the VM tests share: real clients on a headscale of their own, and the
# service in one or more of those tailnets.
{
  module,
  testkit,
  testkitPeer,
}:
let
  cap = "example.com/cap/tsrestic";
in
rec {
  client =
    { config, pkgs, ... }:
    {
      imports = [
        testkitPeer
        module # for its package
      ];
      environment.systemPackages = [
        config.services.tsrestic.package
        pkgs.restic
        pkgs.python3
      ];
      environment.variables.RESTIC_PASSWORD = "geheim";
      virtualisation.memorySize = 512;
    };

  # A headscale and a client of it on one machine.
  tailnet.imports = [
    client
    testkit
  ];

  # Joins the tailnets, each named after the machine of its headscale.
  server =
    tailnets:
    { pkgs, lib, ... }:
    {
      imports = [ module ];

      environment.systemPackages = [ pkgs.restic ];
      environment.variables.RESTIC_PASSWORD = "geheim";

      services.tsrestic = {
        enable = true;
        settings.tailnets = lib.genAttrs tailnets (name: {
          inherit cap;
          hostname = "restic";
          control_url = "http://${name}";
          stores.disk.path = "/srv/${name}";
        });
        authKeyFiles = lib.genAttrs tailnets (name: "/root/${name}.key");
      };
      # The test makes the keys and markers first.
      systemd.services.tsrestic.wantedBy = lib.mkForce [ ];
      systemd.tmpfiles.rules = map (name: "d /srv/${name} 0700 restic restic") tailnets;

      # Without CAP_NET_ADMIN tsnet sends from the interface of the default
      # route, and the driver's own network would be that.
      networking = {
        useDHCP = false;
        interfaces.eth0.useDHCP = lib.mkForce false;
        defaultGateway = {
          address = "192.168.1.254";
          interface = "eth1";
        };
      };

      virtualisation.memorySize = 768;
    };

  script = ''
    CAP = "${cap}"
  ''
  + builtins.readFile ./common.py;
}

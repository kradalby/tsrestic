# What a policy means: real control planes, real clients and real restic. The
# rules in all their variants are in the Go tests, with a fake WhoIs.
args:
let
  common = import ./common.nix args;
in
{
  name = "tsrestic-grants";

  nodes = {
    alpha = common.tailnet;
    reader = common.client;
    beta = common.tailnet;

    server = {
      imports = [
        (common.server [
          "alpha"
          "beta"
        ])
      ];
      services.tsrestic.settings.tailnets.alpha.ops = true;
    };
  };

  testScript = common.script + builtins.readFile ./grants.py;
}

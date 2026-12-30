# The whole service with a real client: headscale, tsnet and real restic. What
# grants mean is in grants.nix. The Go tests cover clouds: only Jotta is linked
# in, and here only the part of it that takes a login token.
args:
let
  common = import ./common.nix args;
in
{
  name = "tsrestic";

  nodes = {
    alpha = common.tailnet;

    server =
      { lib, pkgs, ... }:
      {
        imports = [ (common.server [ "alpha" ]) ];

        environment.systemPackages = [ pkgs.python3 ];

        services.tsrestic = {
          settings.rclone_config = "/var/lib/tsrestic/rclone.conf";
          settings.tailnets.alpha = {
            ops = true;
            # The other value is in grants.nix.
            prune_https = false;
            # Its disk does not mount. Nothing else may notice.
            stores.gone.path = "/srv/gone";
            stores.jotta.rclone = "Jotta:";
          };
          loginTokenFiles.Jotta = "/root/jotta.token";
          prune = {
            web = {
              tailnet = "alpha";
              store = "disk";
              repo = "pruned";
              keep = {
                daily = 1;
                within = "7d";
              };
            };
            gone = {
              tailnet = "alpha";
              store = "gone";
              repo = "any";
              keep.within = "7d";
            };
          };
        };

        boot.supportedFilesystems.zfs = true;
        networking.hostId = "8425e349";

        # The way back: the old server on the same files, as the same user.
        services.restic.server = {
          enable = true;
          dataDir = "/srv/alpha";
          extraFlags = [ "--no-auth" ];
        };

        virtualisation = {
          emptyDiskImages = [ 1024 ];
          memorySize = lib.mkForce 1536;
          fileSystems."/srv/gone" = {
            device = "/dev/disk/by-label/gone";
            fsType = "ext4";
            options = [
              "noauto"
              "x-systemd.device-timeout=1s"
            ];
          };
        };
      };
  };

  testScript =
    common.script
    + ''
      LOSSY = "${./lossy.py}"
      HOG = "${./hog.py}"
      JOTTA = "${./jotta.py}"
    ''
    + builtins.readFile ./service.py;
}

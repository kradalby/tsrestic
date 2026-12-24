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
              passwordFile = "/root/pruned.password";
              keep = {
                daily = 1;
                within = "1h";
              };
            };
            gone = {
              tailnet = "alpha";
              store = "gone";
              repo = "any";
              passwordFile = "/root/pruned.password";
              keep.daily = 1;
            };
          };
          textfileDirectory = "/var/lib/textfile";
        };
        systemd = {
          tmpfiles.rules = [ "d /var/lib/textfile 0755 root root" ];
          services = lib.genAttrs [ "tsrestic-prune-web" "tsrestic-prune-gone" ] (_: {
            serviceConfig.RestartSec = lib.mkForce "5s";
          });
          timers.tsrestic-prune-web-resume.timerConfig.OnBootSec = lib.mkForce "2min";
        };

        boot.supportedFilesystems.zfs = true;
        networking.hostId = "8425e349";

        # The way back: the old server on the same files, as the same user.
        services.restic.server = {
          enable = true;
          dataDir = "/srv/alpha";
          extraFlags = [ "--no-auth" ];
        };

        users.users.reader = {
          isSystemUser = true;
          group = "nogroup";
          extraGroups = [ "restic" ];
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

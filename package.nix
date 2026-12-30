# callPackage-style, so `.override { buildGoModule = …; }` swaps the Go.
{ lib, buildGoModule }:
let
  # TODO(gvisor-patches): drop each one when the gVisor in go.mod contains it,
  # then this list and postConfigure. Progress:
  # https://github.com/kradalby/tsnixcache/issues/14
  # google/gvisor#15432, for the same loss as 16081, made no difference on top of it.
  gvisorPatches = [
    ./nix/patches/gvisor-16081.patch
    ./nix/patches/gvisor-17684.patch
    ./nix/patches/gvisor-resend-timer.patch
  ];
in
buildGoModule {
  pname = "tsrestic";
  version = "0-unstable-2026-12-22";
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./go.mod
      ./go.sum
      (lib.fileset.difference (lib.fileset.fileFilter (f: f.hasExt "go") ./.) ./bench)
    ];
  };
  vendorHash = "sha256-bL/+1XFYj5XU5+KGecQo0ZJmJkPPp4gBwwUyWtdT3C4=";
  # TODO(gvisor-patches): a restore crawls where packets are lost or reordered
  # (tailscale/tailscale#21946, google/gvisor#14092). A plain `go build` does not
  # have these patches.
  # --forward fails the build when upstream already has a patch.
  postConfigure = ''
    chmod -R u+w vendor/gvisor.dev/gvisor/pkg/tcpip/transport/tcp
  ''
  + lib.concatMapStrings (p: ''
    patch --forward --fuzz=0 -p1 -d vendor/gvisor.dev/gvisor <${p}
  '') gvisorPatches;
  subPackages = [ "cmd/tsrestic" ];
  env.CGO_ENABLED = "0";
  # They need restic, so they are a check of their own.
  doCheck = false;
  meta = {
    description = "Append-only restic repositories over Tailscale";
    homepage = "https://github.com/kradalby/tsrestic";
    license = lib.licenses.eupl12;
    mainProgram = "tsrestic";
  };
}

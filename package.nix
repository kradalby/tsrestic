# callPackage-style, so `.override { buildGoModule = …; }` swaps the Go.
{ lib, buildGoModule }:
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

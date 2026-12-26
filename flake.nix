{
  description = "tsrestic - append-only restic repositories over Tailscale";

  # Pins live in .tack/pins.toml (`recomposable = true`); flake.nix only declares
  # placeholders so plain flakes can `follows` them (manic-systems/tack#260).
  inputs = {
    empty = {
      url = "file+https://raw.githubusercontent.com/NixOS/nixpkgs/619c39f6eac5d1ed6b8f073a9414baf7034b2356/nixos/tests/empty-file";
      flake = false;
    };
    nixpkgs.follows = "empty";
    go.follows = "empty";
    flake-utils.follows = "empty";
  };

  outputs =
    { self, ... }@args:
    let
      inputs = (import ./.tack) {
        overrides = args.tackOverrides or { };
        flakeInputs = args;
      };
      inherit (inputs) nixpkgs flake-utils headscale;
      kn = inputs.kranix.lib;
      callApp = pkgs: kn.callGoApp pkgs inputs.go ./package.nix { };
      common = pkgs: {
        inherit pkgs;
        root = ./.;
        pname = "tsrestic";
        inherit (callApp pkgs) vendorHash;
        goSource = inputs.go;
        package = callApp pkgs;
        prettier = true;
        fmtExclude = [ ./bench ];
        treefmtExtra.settings.global.excludes = [
          ".tack/**"
          "bench/**"
        ];
      };
      # What bench/forged_index.sh builds, for the restic that the tests run.
      forge =
        pkgs:
        pkgs.restic.overrideAttrs {
          name = "tsrestic-forge";
          outputs = [ "out" ];
          postPatch = "cp ${./bench/forged_index_test.go} internal/repository/zz_forge_test.go";
          buildPhase = "go test -c -tags forge -o $out ./internal/repository";
          installPhase = "true";
          doCheck = false;
          doInstallCheck = false;
        };
    in
    {
      overlays.default = final: _: { tsrestic = callApp final; };
      nixosModules.default = import ./nix/module.nix { inherit callApp; };
    }
    // flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ] (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        c = common pkgs;
        tools = kn.goDevTools c;
      in
      {
        packages.default = c.package;
        formatter = kn.formatter c;

        devShells.default = pkgs.mkShell {
          packages = [
            tools.go
            tools.gopls
            tools.gotools
            tools.golangci-lint
            tools.gofumpt
            (kn.formatter c)
            pkgs.prek
            pkgs.restic
          ];
          shellHook = ''
            # A go.mod ahead of the pinned Go must fail loudly, not download a
            # toolchain outside the store.
            export GOTOOLCHAIN=local
          '';
        };

        checks = {
          build = c.package;
          gotest = kn.goTest (
            c
            // {
              goRace = true;
              testFlags = [
                "-shuffle=on"
                # Go's own limit is too short for a slow builder.
                "-timeout=30m"
              ];
              nativeCheckInputs = [ pkgs.restic ];
              testEnv =
                "export FORGE_BIN=${forge pkgs}"
                + pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux "\nexport MODULE_CONFIG=${self.checks.${system}.module}";
            }
          );
          golangci-lint = kn.goLint c;
          formatting = kn.goFormat c;
        }
        // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux (
          let
            vmTest =
              file:
              pkgs.testers.runNixOSTest (
                import file {
                  module = self.nixosModules.default;
                  inherit (headscale.nixosModules) testkit;
                  testkitPeer = headscale.nixosModules.testkit-peer;
                }
              );
          in
          {
            module = import ./nix/tests/module.nix {
              inherit nixpkgs pkgs;
              inherit (c) package;
              module = self.nixosModules.default;
            };
            vm = vmTest ./nix/tests/service.nix;
            grants = vmTest ./nix/tests/grants.nix;
          }
        );
      }
    );
}

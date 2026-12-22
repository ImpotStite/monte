{
  description = "monte: Rust trading workspace with Python research and simulation tooling";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    flake-parts = {
      url = "github:hercules-ci/flake-parts";
      inputs.nixpkgs-lib.follows = "nixpkgs";
    };

    # Pins the exact Rust release from rust-toolchain.toml, which nixpkgs'
    # own rustc does not track.
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    crane.url = "github:ipetkov/crane";
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      perSystem =
        {
          system,
          pkgs,
          lib,
          ...
        }:
        let
          # Single source of truth for the Rust release: rust-toolchain.toml,
          # which rustup, the Dockerfile and CI also follow.
          rustChannel = (lib.importTOML ./rust-toolchain.toml).toolchain.channel;
          rustRelease = pkgs.rust-bin.stable.${rustChannel};

          # Interactive toolchain: rustfmt, clippy, docs, plus sources and
          # rust-analyzer for editors.
          rustDevToolchain = rustRelease.default.override {
            extensions = [
              "rust-src"
              "rust-analyzer"
            ];
          };

          # Lean toolchain for hermetic builds and checks.
          craneLib = (inputs.crane.mkLib pkgs).overrideToolchain (
            p: p.rust-bin.stable.${rustChannel}.minimal.override { extensions = [ "clippy" ]; }
          );

          workspace = lib.importTOML ./Cargo.toml;

          # What the binaries are built from: the same paths
          # crates/build_git_commit.rs watches. Keeping docs, Python and
          # fixtures out means editing them does not rebuild the package.
          buildSrc = lib.fileset.toSource {
            root = ./.;
            fileset = lib.fileset.unions [
              ./Cargo.toml
              ./Cargo.lock
              ./clippy.toml
              ./crates
            ];
          };

          # Tests and `--all-targets` lints also read docs, fixtures and
          # example configs from the repository root.
          testSrc = lib.fileset.toSource {
            root = ./.;
            fileset = lib.fileset.difference ./. (
              lib.fileset.unions [
                ./flake.nix
                (lib.fileset.maybeMissing ./flake.lock)
              ]
            );
          };

          commonArgs = {
            pname = "monte";
            inherit (workspace.workspace.package) version;
            src = buildSrc;
            strictDeps = true;
            cargoExtraArgs = "--locked --workspace";
          };

          # Dependencies are compiled once per profile and shared by every
          # derivation using that profile.
          releaseArtifacts = craneLib.buildDepsOnly commonArgs;

          # Tests and lints use the dev profile, as locally and in CI, so
          # overflow checks and debug_assert!s stay on.
          devArgs = commonArgs // {
            CARGO_PROFILE = "dev";
          };
          devArtifacts = craneLib.buildDepsOnly devArgs;

          monte = craneLib.buildPackage (
            commonArgs
            // {
              cargoArtifacts = releaseArtifacts;
              # Tests run in the `nextest` check instead, under the dev profile.
              doCheck = false;
              meta = {
                description = "monte trading, recording, replay and simulation binaries";
                homepage = "https://github.com/monad-xyz/monte";
                license = lib.licenses.asl20;
                mainProgram = "monte_bot";
              };
            }
          );

          pythonTestPackages = ps: [
            ps.pandas
            ps.pytest
            ps.pytest-xdist
          ];

          # The `research` extra from pyproject.toml.
          pythonResearchPackages =
            ps:
            pythonTestPackages ps
            ++ [
              ps.numpy
              ps.scipy
              ps.scikit-learn
              ps.matplotlib
              ps.jupyter
            ];

          # CI tests on Python 3.12; the package needs 3.10 or newer.
          python = pkgs.python312;

          # On Linux, link with mold, as CI does.
          shellStdenv =
            if pkgs.stdenv.hostPlatform.isLinux then
              pkgs.stdenvAdapters.useMoldLinker pkgs.stdenv
            else
              pkgs.stdenv;

          mkMonteShell =
            pythonPackages:
            (pkgs.mkShell.override { stdenv = shellStdenv; }) {
              packages = [
                rustDevToolchain
                pkgs.cargo-nextest
                pkgs.cargo-deny

                (python.withPackages pythonPackages)
                pkgs.ruff

                # LiveViewer UI tests, Data Dashboard and the docs site.
                pkgs.nodejs_22

                # crates/build_git_commit.rs stamps binaries with the commit.
                pkgs.git
              ];

              shellHook = ''
                repo_root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
                export PYTHONPATH="$repo_root/src''${PYTHONPATH:+:$PYTHONPATH}"
                unset repo_root
              '';
            };
        in
        {
          _module.args.pkgs = import inputs.nixpkgs {
            inherit system;
            overlays = [ inputs.rust-overlay.overlays.default ];
          };

          packages = {
            inherit monte;
            default = monte;
          };

          devShells = {
            default = mkMonteShell pythonTestPackages;
            research = mkMonteShell pythonResearchPackages;
          };

          # `nix flake check`: the release build plus the Rust gates from CI.
          # The live-bot simulation_test sweep stays in CI and scripts/test.sh.
          checks = {
            inherit monte;

            clippy = craneLib.cargoClippy (
              devArgs
              // {
                src = testSrc;
                cargoArtifacts = devArtifacts;
                cargoClippyExtraArgs = "--all-targets -- -D warnings";
              }
            );

            nextest = craneLib.cargoNextest (
              devArgs
              // {
                src = testSrc;
                cargoArtifacts = devArtifacts;
                # Tests start local HTTP and WebSocket servers.
                __darwinAllowLocalNetworking = true;
                # Some market data tests drive Python helper scripts.
                nativeCheckInputs = [ python ];
              }
            );
          };

          formatter = pkgs.nixfmt-tree;
        };
    };
}

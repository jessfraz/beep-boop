{
  description = "Beep Boop background sources and scheduled work";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/3ec636362e1816bc2f0888fa0fa2c69f1bc9e504";

  outputs = {
    self,
    nixpkgs,
    ...
  }: let
    systems = ["aarch64-darwin" "x86_64-linux" "aarch64-linux"];
    eachSystem = nixpkgs.lib.genAttrs systems;
  in {
    darwinModules.default = import ./nix/module.nix {inherit self;};
    packages = eachSystem (system: let
      pkgs = import nixpkgs {inherit system;};
      embeddingRuntime = pkgs.llama-cpp.override {
        vulkanSupport = pkgs.stdenv.hostPlatform.isLinux;
        blasSupport = pkgs.stdenv.hostPlatform.isLinux;
      };
      embeddingModel = pkgs.fetchurl {
        url = "https://huggingface.co/Qwen/Qwen3-Embedding-0.6B-GGUF/resolve/370f27d7550e0def9b39c1f16d3fbaa13aa67728/Qwen3-Embedding-0.6B-Q8_0.gguf";
        hash = "sha256-BlB8e0JohGnE5ymLCh4W3v8GyvKRzwpbJ4wwgknD5Dk=";
      };
      runtimeFiles = pkgs.lib.fileset.unions [
        ./runtime/src
        ./runtime/scripts
        ./runtime/package.json
        ./runtime/package-lock.json
        ./runtime/tsconfig.json
      ];
      runtime = pkgs.buildNpmPackage {
        pname = "beep-boop-runtime";
        version = "0.1.0";
        src = pkgs.lib.fileset.toSource {
          root = ./runtime;
          fileset = runtimeFiles;
        };
        nodejs = pkgs.nodejs_26;
        npmDeps = pkgs.importNpmLock {npmRoot = ./runtime;};
        npmConfigHook = pkgs.importNpmLock.npmConfigHook;
        npmFlags = ["--ignore-scripts"];
        postBuild = ''
          npm prune --omit=dev --ignore-scripts --offline
        '';
        installPhase = ''
          runHook preInstall
          mkdir -p "$out/lib/beep-boop-runtime/dist" "$out/lib/beep-boop-runtime/src/generated"
          cp -r dist/src "$out/lib/beep-boop-runtime/dist/"
          cp -r node_modules package.json "$out/lib/beep-boop-runtime/"
          cp src/generated/*.schema.json "$out/lib/beep-boop-runtime/src/generated/"
          runHook postInstall
        '';
      };
      runtimeChecks = runtime.overrideAttrs (_: {
        pname = "beep-boop-runtime-checks";
        src = pkgs.lib.fileset.toSource {
          root = ./runtime;
          fileset = pkgs.lib.fileset.unions [runtimeFiles ./runtime/test];
        };
        postInstall = ''
          cp -r dist/test "$out/lib/beep-boop-runtime/dist/"
        '';
      });
      cli = pkgs.rustPlatform.buildRustPackage {
        pname = "beep-boop";
        version = "0.1.0";
        src = pkgs.lib.fileset.toSource {
          root = ./.;
          fileset = pkgs.lib.fileset.unions [
            ./src
            ./tests
            ./examples
            ./Cargo.toml
            ./Cargo.lock
          ];
        };
        cargoLock.lockFile = ./Cargo.lock;
        cargoBuildFlags = ["--bin" "beep-boop"];
        nativeBuildInputs = [pkgs.makeWrapper];
        nativeCheckInputs = [pkgs.nodejs_26 pkgs.codex pkgs.git pkgs.lsof];
        # macOS Codex requires the managed-preferences service, unavailable
        # inside a Nix build. Both tests run in the CI dev shell on both OSes.
        checkFlags = pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [
          "--skip=codex::tests::native_turn_survives_client_reconnect"
          "--skip=scheduled_jobs_use_separate_native_turns_and_reconcile_a_user_stop"
        ];
        AGENT_RUNTIME_PATH = "${runtime}/lib/beep-boop-runtime/dist/src/bridge.js";
        AGENT_SQLITE_VEC = "${pkgs.sqlite-vec}/lib/vec0${pkgs.stdenv.hostPlatform.extensions.sharedLibrary}";
        preCheck = ''
          # Integration fixtures belong to checks, outside the installed runtime.
          ln -s ${runtimeChecks}/lib/beep-boop-runtime runtime
          patchShebangs tests/fixtures
        '';
        postInstall = ''
          wrapProgram "$out/bin/beep-boop" \
            --set AGENT_RUNTIME_PATH "${runtime}/lib/beep-boop-runtime/dist/src/bridge.js" \
            --set AGENT_LLAMA_SERVER "${embeddingRuntime}/bin/llama-server" \
            --set AGENT_EMBEDDING_MODEL "${embeddingModel}" \
            --set AGENT_SQLITE_VEC "${pkgs.sqlite-vec}/lib/vec0${pkgs.stdenv.hostPlatform.extensions.sharedLibrary}" \
            --prefix PATH : "${pkgs.lib.makeBinPath [pkgs.nodejs_26 pkgs.git pkgs.lsof pkgs.openssh]}" \
            --suffix PATH : /run/current-system/sw/bin
        '';
      };
    in {
      default = cli;
      beep-boop = cli;
      inherit runtime embeddingModel embeddingRuntime;
      sqliteVec = pkgs.sqlite-vec;
    });
    apps = eachSystem (system: {
      default = {
        type = "app";
        program = "${self.packages.${system}.default}/bin/beep-boop";
        meta.description = "Beep Boop background sources and scheduled work";
      };
    });
    devShells = eachSystem (system: let
      pkgs = import nixpkgs {inherit system;};
      tools = {
        packages = with pkgs; [cargo rustc rustfmt clippy codex nodejs_26 pkg-config git lsof actionlint unzip];
        AGENT_SQLITE_VEC = "${pkgs.sqlite-vec}/lib/vec0${pkgs.stdenv.hostPlatform.extensions.sharedLibrary}";
      };
    in {
      default = pkgs.mkShell (tools
        // {
          AGENT_LLAMA_SERVER = "${self.packages.${system}.embeddingRuntime}/bin/llama-server";
          AGENT_EMBEDDING_MODEL = self.packages.${system}.embeddingModel;
        });
      ci = pkgs.mkShell tools;
    });
  };
}

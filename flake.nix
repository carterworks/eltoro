{
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { nixpkgs, ... }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};
      eltoro = pkgs.stdenv.mkDerivation (final: {
        pname = "eltoro";
        version = "0.0.0";
        src = pkgs.lib.fileset.toSource {
          root = ./.;
          fileset = pkgs.lib.fileset.unions [
            ./package.json
            ./pnpm-lock.yaml
            ./pnpm-workspace.yaml
            ./persona.md
            ./src
          ];
        };
        nativeBuildInputs = [
          pkgs.makeWrapper
          pkgs.nodejs_24
          pkgs.pnpm
          pkgs.pnpmConfigHook
        ];
        pnpmDeps = pkgs.fetchPnpmDeps {
          inherit (final) pname version src;
          fetcherVersion = 4;
          hash = "sha256-0us2nV2v6LQwJ+YwY8YLIYgphtQTE00tyN4yFrDmX0o=";
        };
        pnpmInstallFlags = [ "--prod" ];
        dontBuild = true;
        installPhase = ''
          runHook preInstall
          mkdir -p $out/lib/eltoro
          cp -r package.json persona.md src node_modules $out/lib/eltoro/
          makeWrapper ${pkgs.nodejs_24}/bin/node $out/bin/eltoro \
            --add-flags $out/lib/eltoro/src/main.ts \
            --set-default ELTORO_PERSONA $out/lib/eltoro/persona.md
          makeWrapper ${pkgs.nodejs_24}/bin/node $out/bin/eltoro-hands \
            --add-flags $out/lib/eltoro/src/hands/main.ts \
            --suffix PATH : ${pkgs.lib.makeBinPath [ pkgs.bash ]}
          runHook postInstall
        '';
      });
    in
    {
      packages.${system}.default = eltoro;
      devShells.${system}.default = pkgs.mkShell {
        packages = [
          pkgs.nodejs_24
          pkgs.pnpm
        ];
      };
    };
}

{
  description = "resumable-stream: resumable string streams over a Redis-like pub/sub backend";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
      in
      {
        devShells.default = pkgs.mkShell {
          # go must be >= the version in go.mod. gotestsum is pinned via `go tool`,
          # not here. Integration tests need a running Docker daemon.
          packages = with pkgs; [
            go
            gopls
            gotools
            golangci-lint
            delve
            redis
          ];
        };
      });
}

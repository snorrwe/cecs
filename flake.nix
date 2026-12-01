{
  description = "cecs devshell";

  outputs =
    { self, ... }@args:
    let
      inputs = (import ./.tack) { overrides = args.tackOverrides or { }; };
      inherit (inputs)
        nixpkgs
        rust-overlay
        flake-utils
        ;
    in
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };
      in
      with pkgs;
      {
        devShells.default = mkShell {
          buildInputs = [
            (rust-bin.nightly.latest.default.override {
              extensions = [
                "rust-src"
                "rust-analyzer"
                "rustfmt"
                "clippy"
              ];
              targets = [ ];
            })
            cargo-nextest
            cargo-edit
            cargo-all-features
            just
            git
            git-cliff

            lldb

            # benchmarks
            gnuplot

            tack
          ];
        };
      }
    );
}

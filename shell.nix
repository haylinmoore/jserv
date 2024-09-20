{ pkgs ? import <nixpkgs> {}}:

pkgs.mkShell {
  buildInputs = with pkgs; [
    rustc
    cargo
    rustfmt
    rust-analyzer
    clippy
    gleam
    gnumake
    nodePackages.npm
    nodejs_22
  ];

  RUST_BACKTRACE = 1;
}

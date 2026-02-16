{
  pkgs ? import <nixpkgs> { },
}:

pkgs.mkShell {
  buildInputs = with pkgs; [
    rustc
    cargo
    rustfmt
    rust-analyzer
    clippy
    gnumake
    treefmt
    nodePackages.prettier
    taplo
    nixfmt
  ];

  RUST_BACKTRACE = 1;
}

{
  description = "kakitome (書留, registered mail): delivery-proof test harness. Numbered load, a receipt ledger, and a verifier that proves count-in == count-out per sink.";

  inputs = {
    substrate.url = "github:pleme-io/substrate";
    nixpkgs.follows = "substrate/nixpkgs";
  };

  outputs = { substrate, nixpkgs, ... }:
    let
      lib = nixpkgs.lib;
      systems = [ "aarch64-darwin" "x86_64-linux" "aarch64-linux" ];
      off = { enable = false; reason = "the workspace tests run once, under kakitome-verify's checks.tests"; };
      members = {
        kakitome-verify = substrate.rust.service {
          src = ./.;
          member = "kakitome-verify";
          tests.cargo = {
            nativeBuildInputs = [ "nats-server" ];
            env = { KAKITOME_REQUIRE_NATS = "1"; };
            runs = [ { args = [ "--workspace" "--all-targets" ]; } ];
          };
        };
        kakitome-load = substrate.rust.service { src = ./.; member = "kakitome-load"; tests = off; };
        kakitome-receive = substrate.rust.service { src = ./.; member = "kakitome-receive"; tests = off; };
      };
      perMember = system: f:
        lib.foldl' (acc: name: acc // f name members.${name}) { } (builtins.attrNames members);
      images = system: name: flake:
        lib.mapAttrs' (attr: drv: lib.nameValuePair "${name}-${attr}" drv)
          (lib.filterAttrs (attr: _: lib.hasPrefix "dockerImage-" attr) (flake.packages.${system} or { }));
      verify = members.kakitome-verify;
    in
    verify // {
      packages = lib.genAttrs systems (system:
        (verify.packages.${system} or { })
        // perMember system (name: flake: { ${name} = flake.packages.${system}.default; } // images system name flake));
      checks = lib.genAttrs systems (system:
        (verify.checks.${system} or { })
        // perMember system (name: flake: { "${name}-build" = flake.checks.${system}.build; }));
    };
}

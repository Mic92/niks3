{
  pkgs,
}:
let
  wrapper = pkgs.treefmt.withConfig {
    runtimeInputs = [
      pkgs.nixfmt
      pkgs.deadnix
      pkgs.gofumpt
      pkgs.yamlfmt
      pkgs.mdformat
      pkgs.sqlfluff
    ];
    settings = {
      excludes = [
        ".envrc"
        "*.lock"
        "go.mod"
        "go.sum"
        ".gitignore"
        "LICENSE"
      ];
      formatter = {
        nixfmt = {
          command = "nixfmt";
          includes = [ "*.nix" ];
        };
        deadnix = {
          command = "deadnix";
          options = [ "--edit" ];
          includes = [ "*.nix" ];
        };
        gofumpt = {
          command = "gofumpt";
          options = [ "-w" ];
          includes = [ "*.go" ];
        };
        yamlfmt = {
          command = "yamlfmt";
          includes = [
            "*.yaml"
            "*.yml"
          ];
          # Helm templates are Go templates, not valid YAML.
          excludes = [ "deploy/helm/*/templates/*" ];
        };
        mdformat = {
          command = "mdformat";
          includes = [ "*.md" ];
        };
        sqlfluff = {
          command = "sqlfluff";
          options = [
            "format"
            "--disable-progress-bar"
            # The multiprocessing pool hangs in the macOS sandbox after the
            # workers exit.
            "--processes"
            "1"
            "--dialect=postgres"
          ];
          includes = [ "*.sql" ];
          excludes = [ "server/pg/query.sql" ];
        };
      };
    };
  };
in
{
  inherit wrapper;
  check =
    src:
    pkgs.runCommand "treefmt-check"
      {
        nativeBuildInputs = [
          wrapper
          pkgs.git
        ];
      }
      ''
        cp -r ${src} src
        chmod -R +w src
        cd src
        # treefmt lists the files to format through git
        git init --quiet
        git add .
        treefmt --ci
        touch $out
      '';
}

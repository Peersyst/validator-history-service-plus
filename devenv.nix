{
  pkgs,
  config,
  lib,
  ...
}:

{
  packages = [
    pkgs.curl
    pkgs.git
    pkgs.gnumake
    pkgs.jq
  ];

  languages.javascript = {
    enable = true;
    package = pkgs.nodejs_24;
    corepack.enable = true;
    lsp.enable = false;
  };

  dotenv.enable = true;

  # Keep the local observer and migrations on the database managed by devenv.
  env = {
    DATABASE_URL = "postgres://vhs:vhs@127.0.0.1:${toString config.env.PGPORT}/vhs_plus";
    NODE_ENV = "development";
    POSTGRES_SSL_MODE = "disable";
  };

  services.postgres = {
    enable = true;
    package = pkgs.postgresql_16;
    listen_addresses = "127.0.0.1";
    port = 55432;
    initialDatabases = [
      {
        name = "vhs_plus";
        user = "vhs";
        pass = "vhs";
      }
    ];
    hbaConf = ''
      local all all trust
      host all all 127.0.0.1/32 scram-sha-256
    '';
  };

  processes.postgres.ready.exec = lib.mkForce ''
    test -f "$PGDATA/.devenv_initialized" &&
      vhs-psql -X -v ON_ERROR_STOP=1 -c 'SELECT 1' >/dev/null
  '';

  processes.observer = {
    after = [ "devenv:processes:postgres" ];
    exec = ''
      set -euo pipefail
      pnpm build
      pnpm db:migrate
      exec node apps/observer/dist/main.js
    '';
    restart.on = "never";
    # Allow the observer's 45-second shutdown watchdog to finish before SIGKILL.
    shutdown.grace = 50;
  };

  scripts.vhs-psql = {
    description = "Open the local VHS+ database";
    exec = ''exec psql "$DATABASE_URL" "$@"'';
  };
}

{
  craneLib,
  lib,
  nix2container,
  pkgs,
}:
let
  postgresql = pkgs.postgresql_15.withPackages (ps: [ ps.pg_cron ]);

  # Nest all layers so that prior layers are dependencies of later layers.
  # This way, we should avoid redundant dependencies.
  foldImageLayers =
    let
      mergeToLayer =
        priorLayers: component:
        assert builtins.isList priorLayers;
        assert builtins.isAttrs component;
        let
          layer = nix2container.buildLayer (
            component
            // {
              layers = priorLayers;
            }
          );
        in
        priorLayers ++ [ layer ];
    in
    layers: lib.foldl mergeToLayer [ ] layers;

  migrationSrc = lib.fileset.toSource {
    root = ./oneshot-migration;
    fileset = craneLib.fileset.commonCargoSources ./oneshot-migration;
  };

  oneshot-migration = craneLib.buildPackage {
    src = migrationSrc;
    strictDeps = true;
    preBuild = ''
      ln -sfn ${./migrations} ../migrations
    '';
  };

  rootDir = pkgs.runCommand "postgres-rsync-sjtug-root" { } ''
    mkdir -p \
      $out/bin \
      $out/etc/postgresql \
      $out/docker-entrypoint-initdb.d \
      $out/tmp \
      $out/usr/bin \
      $out/var/lib/postgresql/data \
      $out/var/run/postgresql

    cp ${./postgresql.conf} $out/etc/postgresql/postgresql.conf
    cp ${./setup.sh} $out/docker-entrypoint-initdb.d/setup.sh
    ln -s ${pkgs.bash}/bin/bash $out/bin/bash
    ln -s ${pkgs.bash}/bin/sh $out/bin/sh
    ln -s ${pkgs.coreutils}/bin/env $out/usr/bin/env

    cat > $out/etc/passwd <<'EOF'
    root:x:0:0:root:/root:/bin/sh
    postgres:x:999:999:PostgreSQL Server:/var/lib/postgresql:/bin/sh
    EOF

    cat > $out/etc/group <<'EOF'
    root:x:0:
    postgres:x:999:
    EOF
  '';

  entrypoint = pkgs.writeShellApplication {
    name = "postgres-rsync-sjtug-entrypoint";
    runtimeInputs = [
      pkgs.bash
      pkgs.coreutils
      pkgs.su-exec
      postgresql
      oneshot-migration
    ];
    text = ''
      set -euo pipefail

      : "''${POSTGRES_USER:=rsync-sjtug}"
      : "''${POSTGRES_DB:=$POSTGRES_USER}"
      : "''${PGDATA:=/var/lib/postgresql/data}"
      : "''${PGHOST:=/var/run/postgresql}"

      export POSTGRES_USER POSTGRES_DB PGDATA PGHOST

      if [ "$(id -u)" = "0" ]; then
        mkdir -p "$PGDATA" "$PGHOST"
        chmod 700 "$PGDATA"
        chmod 3775 "$PGHOST"
        chown -R postgres:postgres "$PGDATA" "$PGHOST"
        exec su-exec postgres:postgres "$0" "$@"
      fi

      # postgresql.conf hardcodes the default name.
      cron_opt="cron.database_name=$POSTGRES_DB"

      # Set up in a subdirectory, so that an interrupted setup starts over.
      init="$PGDATA/.init"
      if [ ! -s "$PGDATA/PG_VERSION" ]; then
        if [ ! -e "$init/.ready" ] || [ ! -s "$init/PG_VERSION" ]; then
          rm -rf "$init"
          initdb -D "$init" --username="$POSTGRES_USER"
          cat >> "$init/pg_hba.conf" <<'EOF'
      host    all             all             0.0.0.0/0               trust
      host    all             all             ::/0                    trust
      EOF

          # initdb already creates the postgres database.
          if [ "$POSTGRES_DB" != postgres ]; then
            pg_ctl -D "$init" \
              -o "-c listen_addresses= -c unix_socket_directories=$PGHOST" \
              -w start
            createdb --username="$POSTGRES_USER" "$POSTGRES_DB"
            pg_ctl -D "$init" -m fast -w stop
          fi

          pg_ctl -D "$init" \
            -o "-c config_file=/etc/postgresql/postgresql.conf -c $cron_opt -c listen_addresses= -c unix_socket_directories=$PGHOST" \
            -w start

          bash /docker-entrypoint-initdb.d/setup.sh

          pg_ctl -D "$init" -m fast -w stop
          touch "$init/.ready"
          sync
        fi

        # Resume a partial move. Only entries still in .init can collide with
        # leftovers from an older attempt. Preserve them rather than wiping PGDATA.
        backup=
        for file in "$init"/*; do
          [ "$file" != "$init/PG_VERSION" ] || continue
          dest="$PGDATA/''${file##*/}"
          if [ -e "$dest" ] || [ -L "$dest" ]; then
            if [ -z "$backup" ]; then
              backup=$(mktemp -d "$PGDATA/.incomplete.XXXXXXXX")
              echo "Moving conflicting database files to $backup" >&2
            fi
            mv -- "$dest" "$backup/"
          fi
          mv -T -- "$file" "$dest"
        done
        # PG_VERSION must be last because it marks the setup as complete.
        sync
        mv -T -- "$init/PG_VERSION" "$PGDATA/PG_VERSION"

        # Only clean up our own staging directory, never an existing volume's .init.
        rm -- "$init/.ready"
        rmdir --ignore-fail-on-non-empty -- "$init"
      fi

      exec postgres -D "$PGDATA" "$@" -c "$cron_opt"
    '';
  };
in
nix2container.buildImage {
  name = "photonquantum/postgres-rsync-sjtug";
  tag = "latest";

  copyToRoot = [
    rootDir
  ];

  layers =
    let
      layerDefs = [
        { deps = [ oneshot-migration ]; }
        { deps = [ postgresql ]; }
        {
          deps = [
            pkgs.bash
            pkgs.coreutils
            pkgs.su-exec
          ];
        }
        { deps = [ entrypoint ]; }
      ];
    in
    foldImageLayers layerDefs;

  perms = [
    {
      path = rootDir;
      regex = "tmp";
      mode = "1777";
    }
    {
      path = rootDir;
      regex = "var/lib/postgresql/data";
      mode = "0700";
      uid = 999;
      gid = 999;
    }
    {
      path = rootDir;
      regex = "var/run/postgresql";
      mode = "3775";
      uid = 999;
      gid = 999;
    }
  ];

  config = {
    Cmd = [
      "-c"
      "config_file=/etc/postgresql/postgresql.conf"
      "-c"
      "unix_socket_directories=/var/run/postgresql"
    ];
    Entrypoint = [ "${entrypoint}/bin/postgres-rsync-sjtug-entrypoint" ];
    Env = [
      "POSTGRES_USER=rsync-sjtug"
      "POSTGRES_DB=rsync-sjtug"
      "PGDATA=/var/lib/postgresql/data"
      "PGHOST=/var/run/postgresql"
      "PATH=${
        lib.makeBinPath [
          postgresql
          oneshot-migration
          pkgs.bash
          pkgs.coreutils
          pkgs.su-exec
        ]
      }"
    ];
    ExposedPorts."5432/tcp" = { };
    # SIGTERM waits for all clients to disconnect, which the gateway never does.
    StopSignal = "SIGINT";
    User = "0";
    Volumes."/var/lib/postgresql/data" = { };
    WorkingDir = "/";
  };
}

# tsrestic

Append-only [restic](https://restic.net) repositories over Tailscale. A machine can add
to its repository and read it, but not delete or change what is there. So whoever breaks
into the machine cannot destroy its backups.

- `tsrestic serve` joins one or more tailnets and stores repositories on disk or in
  Jottacloud. It knows no repository password.
- `tsrestic prune` runs beside it, checks one repository and deletes its old snapshots.

## Access

Grants in the tailnet policy decide everything. The server has no list of repositories.

```hujson
{
  "src": ["tag:web"],
  "dst": ["tag:tsrestic"],
  "ip": ["tcp:80"], // app alone opens no port
  "app": {
    "kradalby.no/cap/tsrestic": [
      { "action": ["read", "append"], "repo": ["disk/web", "jotta/web"] },
    ],
  },
}
```

| Action   | Allows                                                               |
| -------- | -------------------------------------------------------------------- |
| `read`   | fetch and list files                                                 |
| `append` | add new files, create a repository that does not exist, remove locks |

- No action deletes: `forget`, `prune` and `key add` get a 403.
- A repository is `<store>/<repo>`. `*` matches inside one part, as in `disk/*`. Never
  grant `append` with it: the client could create repositories without end.
- A backup needs both actions. A client with only `read` needs `--no-lock`.
- Grants add up, but one with a mistake in it denies its clients everything.

```sh
export RESTIC_REPOSITORY=rest:http://restic/disk/web/
restic init
restic --retry-lock 2h backup /srv # waits for a prune
```

## Run

`tsrestic serve --config FILE` reads HuJSON, which is JSON with comments:

```hujson
{
  "rclone_config": "/var/lib/tsrestic/rclone.conf", // only for a store with rclone
  "login_token_files": { "Jotta": "/run/agenix/tsrestic-jotta" }, // for the first login
  "tailnets": {
    "home": {
      "hostname": "restic",
      "auth_key_file": "/run/agenix/tsrestic-home", // for the first login
      "cap": "kradalby.no/cap/tsrestic",
      "ops": true, // /metrics and /debug, for kradalby.no/cap/ops
      "stores": {
        "disk": { "path": "/storage/restic" },
        "jotta": { "rclone": "Jotta:" }, // or "Jotta:folder"
      },
    },
  },
}
```

A Headscale tailnet also needs `control_url`. A tailnet reaches only its own stores, and
no two stores may share storage. On NixOS, import `nixosModules.default`, write the same
in `services.tsrestic.settings`, and give the keys as `authKeyFiles.<tailnet>` and
`loginTokenFiles.<section>`.

- **Disk:** once it is mounted, make an empty file by hand:
  `sudo -u restic touch /storage/restic/.tsrestic`. Without it the store answers 503, so
  an empty mount point never passes for a new store.
- **Jottacloud:** make a "Personal login token" on <https://www.jottacloud.com/web/secure>
  and give it as a secret file, as below. It works once: the server trades it for a login
  when it starts, and rclone keeps that in `rclone_config`, which must stay writable for
  user `restic`. Never copy that file, because Jotta ends a login that two programs renew.
  If the journal says that Jotta refused the token, or `invalid_grant`, put a new token in
  the secret and restart. An `rclone.conf` that has a login already needs no token.
  `hard_delete = true` is refused: the trash is the only undo.

```nix
services.tsrestic = {
  settings.rclone_config = "/var/lib/tsrestic/rclone.conf";
  settings.tailnets.home.stores.jotta.rclone = "Jotta:";
  loginTokenFiles.Jotta = config.age.secrets.tsrestic-jotta.path;
};
```

## Prune

A repository is pruned only if it is listed. Each gets a unit `tsrestic-prune-<name>`.

```nix
services.tsrestic = {
  prune.web = {
    tailnet = "home";
    store = "disk";
    repo = "web";
    passwordFile = "/run/agenix/restic-web";
    keep = { daily = 7; weekly = 5; within = "14d"; };
    readParts = 1; # weeks over which to read all data, for a slow cloud
    startAt = "weekly"; # not more often than once in three days
  };
  textfileDirectory = "/var/lib/prometheus-node-exporter-textfile";
};
```

`keep` has no `last`, or a client could push out good snapshots with a few new ones.
A run stops at the first step that fails:

1. Look for an undo. A disk needs a ZFS snapshot less than 25 hours old.
2. Wait up to 2 hours for client locks. Remove those older than 35 minutes.
3. Take a hold: uploads get a 503 until the run ends.
4. Compare the time in each snapshot with its arrival. They may differ by 48 hours. One
   that differs more stops every run until a person removes it.
5. `restic repair index --read-all-packs`, because a client can forge an index.
6. `restic check` on all data, or on this week's part.
7. `restic forget`, then `restic prune`. No backup is deleted before this.

A failed run starts once more after 40 minutes, and one that a power loss cut off
40 minutes after boot. systemd allows two starts in three days. After two failures, run
`systemctl reset-failed tsrestic-prune-web` before a start by hand.

`textfileDirectory` is for node_exporter: `tsrestic_prune_success` (0 or 1) and
`tsrestic_prune_last_run_timestamp_seconds`.

## By hand

`/run/tsrestic/local.sock` opens every repository to root and group `restic`, without a
grant. A delete also needs a hold, which lasts as long as this command:

```sh
curl -fsSN --unix-socket /run/tsrestic/local.sock -X POST http://x/-/hold/home/disk/web
```

When the journal of `tsrestic` says `hold taken`, use another terminal, then stop `curl`:

```sh
restic -r rest:http+unix:///run/tsrestic/local.sock:/home/disk/web/ forget <snapshot>
```

A person must remove these leftovers from the storage itself:

- `locks/*-tmp-*`, from a restic that was killed while it used the directory without the
  server. It blocks every prune.
- `keys/*` without a `config`, from an interrupted `restic init`. It blocks the next one.
- `*.rest-server-temp*`, from a server that was killed during an upload. It takes space.

## Limits

- One client can have 12 connections open, and all clients together 32. The server hangs
  up on the rest, and restic tries again for 15 minutes. `local.sock` has no limit.
- This keeps the server within the 1 GiB that the NixOS module gives it. Without the
  module, set `GOMEMLIMIT=800MiB`.
- Jotta ignores case: `jotta/web` and `jotta/Web` are one repository, but two in a grant.
- With `readParts = 3`, a forged pack can pass for up to 3 weeks.
- Never run the old rest-server on the same files once a prune timer is on. It knows no
  hold.
- The group of a prune unit opens the socket for every repository. Only the password
  limits the unit to one.

`nix flake check` runs all tests. Licence: EUPL-1.2.

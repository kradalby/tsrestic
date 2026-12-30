# tsrestic

Append-only [restic](https://restic.net) repositories over Tailscale. A machine can add
to its repository and read it, but not delete or change what is there. So whoever breaks
into the machine cannot destroy its backups. A [prune](#prune) limits that to the snapshots
in a window of at least 7 days: over time, such a person can push out older ones.

- `tsrestic serve` joins one or more tailnets and stores repositories on disk or in
  Jottacloud. It stores no repository password.
- `tsrestic prune` runs on a client, and asks the server to check its repository and delete
  old snapshots.

## Access

Grants in the tailnet policy decide everything. The server has no list of repositories.

```hujson
{
  "src": ["tag:web"],
  "dst": ["tag:tsrestic"],
  "ip": ["tcp:80", "tcp:443"], // app alone opens no port. 443 is for prune
  "app": {
    "kradalby.no/cap/tsrestic": [
      {
        "action": ["read", "append", "prune"],
        "repo": ["disk/web", "jotta/web"],
      },
    ],
  },
}
```

| Action   | Allows                                                               |
| -------- | -------------------------------------------------------------------- |
| `read`   | fetch and list files                                                 |
| `append` | add new files, create a repository that does not exist, remove locks |
| `prune`  | start the prune that the server has configured, see below            |

- Give each machine a repository of its own. Two on one can remove each other's locks, and a
  prune then does not wait for the other's backup.
- No action deletes: `restic forget`, `restic prune` and `restic key add` get a 403.
- A repository is `<store>/<repo>`. `*` matches inside one part, as in `disk/*`. Never
  grant `append` with it: the client could create repositories without end.
- `prune` alone still shows a client the host names, paths and times of the snapshots, in what
  the prune prints.
- A backup needs `read` and `append`. A client with only `read` needs `--no-lock`.
- Names have no upper case, because Jotta and some disks ignore it: `disk/Web` gets a 400.
- Grants add up, but one with a mistake in it denies its clients everything.

```sh
export RESTIC_REPOSITORY=rest:http://restic/disk/web/
restic init
restic --retry-lock 2h backup /srv # waits for the lock of a prune
```

`--retry-lock` covers only a lock that restic can see. While a prune has none, or the cloud
hides it, restic gets errors, and gives up if they go on for 15 minutes or more. So the timer
of a backup should run all of it again after a failure.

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
      "ops": true, // /metrics and /debug of all tailnets, for kradalby.no/cap/ops
      "prune_https": true, // the default
      "stores": {
        "disk": {
          "path": "/storage/restic",
          "prune": {
            "web": {
              "keep": ["--keep-daily=30", "--keep-within=14d"],
            },
          },
        },
        "jotta": { "rclone": "Jotta:" }, // or "Jotta:folder"
      },
    },
  },
}
```

A Headscale tailnet also needs `control_url`. A tailnet reaches only its own stores. No two
stores may share storage: the server cannot see it if two logins reach the same folder of
one account, or two mounts the same disk, and a prune in one then ignores the clients of
the other. On NixOS, import `nixosModules.default`, write the same
in `services.tsrestic.settings`, and give the keys as `authKeyFiles.<tailnet>` and
`loginTokenFiles.<section>`. The server does not start without these files, also when it has the
login by now: remove the setting before the file.

- **Disk:** once it is mounted, make an empty file by hand:
  `sudo -u restic touch /storage/restic/.tsrestic`. Without it the store answers 503, so
  an empty mount point never passes for a new store. Stop the server before you unmount or
  replace the disk: if the store is a directory inside the mount, the unit keeps writing to the
  old one.
- **Jottacloud:** make a "Personal login token" on <https://www.jottacloud.com/web/secure>
  and give it as a secret file, as below. It works once: the server trades it for a login
  when it starts, and rclone keeps that in `rclone_config`, which must stay writable for
  user `restic`. Never copy that file, because Jotta ends a login that two programs renew.
  If the journal says that Jotta refused the token, or `invalid_grant`, put a new token in
  the secret and restart. An `rclone.conf` that has a login already needs no token.
  `hard_delete`, `no_versions` and `trashed_only` are refused: the trash is the only undo.

```nix
services.tsrestic = {
  settings.rclone_config = "/var/lib/tsrestic/rclone.conf";
  settings.tailnets.home.stores.jotta.rclone = "Jotta:";
  loginTokenFiles.Jotta = config.age.secrets.tsrestic-jotta.path;
};
```

## Prune

A client asks for it, and sends its password along. The server keeps no password: it has
this one in memory until the run ends. The client has no say in what is deleted.

```sh
tsrestic prune --password-file /run/agenix/restic-web https://restic.example.ts.net/disk/web
```

It prints what the server does. The exit code is 0 only if all went well. HTTPS needs the
full name of the server, and its first call may fail while the certificate is made. The
password leaves the client only once the server accepts the call, for which it has 2 minutes.
After `--timeout`, 25 hours by default, the client gives up.

The server has the rules. A repository without any is never pruned:

```nix
services.tsrestic.prune.web = {
  tailnet = "home";
  store = "disk";
  repo = "web";
  keep = { daily = 30; weekly = 10; within = "14d"; };
};
```

`keep` needs a `within` of at least 7 days, as in `1y5m14d12h`. It keeps all snapshots of
that time up to the newest, and no client can push one of these out. Older ones, which only
the other rules keep, a client can push out over time with junk that has an honest date. So
make the window longer than you need to notice a break-in. The newest may be dated up to
48 hours ahead, which makes the window shorter by that. A month always counts as more than
7 days. There is no `last`.

Without the module, `restic` must be in `PATH`, and `zfs` for a disk.

A prune over plain HTTP is refused. Set `prune_https` of a tailnet to `false` only if its
control server gives no certificates: then only WireGuard protects the password.

A run stops at the first step that fails:

1. Wait up to 2 hours in all for client locks, also for those that the cloud does not list.
   Remove those older than 35 minutes. A second call for the same repository gets a 409.
2. Wait for the prune of another repository. Take a hold: uploads and new locks get a 503 until
   the run ends. Then look for client locks again, and if there is one, start over. The same if
   an upload does not end within a minute. All that counts in the 2 hours, but not the wait for
   the other prune.
3. Look for an undo. A disk needs a ZFS snapshot less than 25 hours old, here and again right
   before step 8. Nothing holds that snapshot after this, so keep each one for some days.
4. Note the names of all snapshots, indexes and packs. The run ends if a list fails or has
   others than it should, if a pack cannot be read, if there is no snapshot, or if the two ways
   to list in Jottacloud differ.
5. Look at the ID in the config, after which restic names a directory in its cache. One that
   restic does not make ends the run. Compare the time in each snapshot with its arrival. They
   may differ by 48 hours. One that differs more stops every run until a person removes it.
   History that was copied in keeps its old dates, so it does that too.
6. `restic repair index --read-all-packs`, because a client can forge an index.
7. `restic check --read-data`, on all data. restic may keep a pack that a client forged in
   place of a good one, and only this finds it. From Jotta it is a slow download of the whole
   repository, which has to end within the 24 hours: prune such a repository less often.
8. `restic forget`, then `restic prune`. No backup is deleted before this. A file that the
   storage does not delete makes the run fail.

It also stops, and removes its lock, when the client leaves, when the server stops, and 24
hours after the call. If a lock is still in the list after a run, because `restic` was killed
or the storage did not delete it, the server removes it at the end of the run, at its start and
each hour. For a day it also removes one that the storage stores late. If the storage hangs in
a change, the hold stays until that is done, and other repositories go on. A disk that stalls
outside of a change can keep them waiting too, until the server restarts.

If a run removed the lock of a client, that repository takes no backup until a client stores
a new lock: the one that lost its lock fails, because its data may be gone. This does not catch
it if another client, or another restic command on the same machine, took a lock meanwhile, or
if the server restarted.

The server remembers the snapshots and indexes that it stored, listed or deleted, up to 100,000 of
each in a repository. A prune does not start if the storage lacks one, and a list for a client
leaves out one that is deleted: a cloud may list wrong for a while. A backup only sends data again
if it lacks an index. A list that also lacks what is there is old, and the client has to ask again.
If a deleted index stays in the list, the next prune deletes it again. The same goes for an index
whose upload failed, and which turns up after a prune did not find it. If a prune finds no longer
in the list what the server has only from a list of a client or of a prune that failed, it asks for
the file by name. A file that is there stops each prune until it is in the list again, and one that
is gone stops only this one. If a client stored more than the server could remember, a prune says
so: restart the server, and prune before the next backup. A restart forgets all this. So also
restart it after you change a repository by hand, or bring an old state of it back.

A cloud may delete a pack later than it says, or damage one that a prune sends. So the next run
hides from restic the packs that an earlier one deleted or could not store and that are still
there, and deletes them once nothing needed them. If `restic check` misses such a pack, a client
has put it back into use, with `restic repair index` or by sending deleted files again. Nothing is
deleted then, and each run stops until a restart of the server, which takes the pack for good
again. Do that only if the pack is there to stay: a delete that still comes breaks the backup.

Run a prune from a timer that tries again. The 24 hours include the wait for the prune of others,
so do not start the timers of big repositories together. On a client, `nixosModules.default`
gives the package without `enable`:

```nix
systemd.services.restic-prune = {
  startAt = "weekly";
  startLimitBurst = 2;
  startLimitIntervalSec = 3 * 24 * 60 * 60;
  serviceConfig = {
    Type = "oneshot";
    ExecStart = "${config.services.tsrestic.package}/bin/tsrestic prune --password-file %d/password https://restic.example.ts.net/disk/web";
    LoadCredential = "password:/run/agenix/restic-web";
    Restart = "on-failure";
    RestartSec = "40min"; # by then a lock that a crash left is old enough to remove
  };
};
```

`/metrics` has `tsrestic_prune_success` (0 or 1) and
`tsrestic_prune_last_run_timestamp_seconds`. A restart of the server forgets both until the
next run. Alert on both, because the timestamp counts failed runs too:

```promql
last_over_time(tsrestic_prune_success[14d]) == 0
time() - last_over_time(tsrestic_prune_last_run_timestamp_seconds[14d]) > 8 * 24 * 3600
```

A repository whose timer never ran has neither. `absent_over_time` finds it by its labels.

## By hand

A person must remove these from the storage itself, and then restart the server:

- `snapshots/<id>` with a doubtful time, as step 5 names it.
- `locks/<id>` for which the storage has no time. It counts as in use for good.
- `locks/*-tmp-*`, from a restic that was killed while it used the directory without the
  server. It blocks every prune.
- `keys/*` without a `config`, from an interrupted `restic init`. It blocks the next one.
- An object that the server calls damaged, from an upload to a cloud that broke. In `config`
  it blocks the repository, in `index` its backups until the next prune, in `snapshots` and
  `data` every prune. The server removes only a pack that a prune sent, with the next prune, if it
  did not restart meanwhile.
- `*.rest-server-temp*`, from a server that was killed during an upload. It takes space.

## Limits

- One client can have 12 connections open, and all clients together 32. The server hangs
  up on the rest, and restic tries again for 15 minutes.
- This keeps the server within 1 GiB. Without the module, set `GOMEMLIMIT=800MiB`. The
  `restic` of a prune does not get that limit.
- That `restic` needs about 0.6 GiB for each million blobs, and only one runs at a time. The
  module allows 3 GiB for the server and `restic` together: raise `MemoryMax` of the unit
  for a big repository. If memory runs out, the kernel prefers to kill `restic`,
  and then only the prune fails.
- Its cache in `/var/cache/tsrestic` grows with what clients store, and has no limit. If you do
  not trust the clients, give that directory a file system or a quota of its own.
- `restic` runs with the rights of the server, on data that clients made. Its socket opens one
  repository, but a bug in `restic` could give a client all of them.
- Only the Nix package has the gVisor patches without which a restore crawls where packets
  get lost or arrive out of order. They need `TS_NETSTACK_ENABLE_RACK=true`, which the module
  sets for it. Never set that for another build: a restore then crawls or hangs after packet
  loss.
- Never run the old rest-server on the same files once something prunes. It knows no hold.
- During a prune, root on the server can read the password from the memory of `tsrestic` or
  `restic`. The module keeps it out of swap and core dumps. Go does not wipe every copy, so
  it may stay in memory for longer than the run.

`nix flake check` runs all tests. Licence: EUPL-1.2.

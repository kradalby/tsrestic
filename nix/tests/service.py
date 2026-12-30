import base64

start_all()
alpha.wait_for_unit("headscale.service")
set_policy(
    alpha,
    allow("client", ["read", "append", "prune"], ["disk/main", "disk/missing", "disk/pruned", "gone/*"]),
    grant("client", {"kradalby.no/cap/ops": [{"metrics": True}]}),
)
join(alpha, alpha, "client")
server.wait_for_unit("multi-user.target")
server.succeed(
    "zpool create -O mountpoint=none tank /dev/vdb",
    "zfs create -o mountpoint=/srv/alpha tank/alpha",
    "chown restic:restic /srv/alpha && chmod 0700 /srv/alpha",
)
login = {"username": "u", "well_known_link": "http://127.0.0.1:8002", "auth_token": "once"}
token = base64.urlsafe_b64encode(json.dumps(login).encode()).decode().rstrip("=")
server.succeed(
    f"echo {token} >/root/jotta.token && chmod 0400 /root/jotta.token",
    f"systemd-run --unit jotta python3 {JOTTA} 8002",
)
server.wait_for_open_port(8002)
(disk,) = start_server(alpha)
main = f"restic -r rest:{disk}/disk/main/"

with subtest("a grant and init by the client are all it takes"):
    # 404 says that the grant is there, and the repository is not.
    wait_for_status(alpha, disk, "/disk/main/config", 404)
    out = alpha.fail(f"{main} backup /etc/hosts 2>&1")
    if "repository does not exist" not in out:
        raise Exception(f"unclear error: {out}")
    server.fail("test -e /srv/alpha/main")

    alpha.succeed(f"{main} init")
    before = files()
    out = alpha.fail(f"{main} init 2>&1")
    if "config file already exists" not in out:
        raise Exception(f"unclear error: {out}")
    alpha.succeed("echo second >/tmp/password")
    out = alpha.fail(f"{main} key add --new-password-file /tmp/password 2>&1")
    if "403 Forbidden" not in out:
        raise Exception(f"unclear error: {out}")
    if files() != before:
        raise Exception("a repository was created twice")

with subtest("a disk that does not mount stops nothing else"):
    server.fail("mountpoint /srv/gone")
    server.succeed("systemctl show -P Wants tsrestic | grep srv-gone.mount")
    for path in ("config", "snapshots/"):
        if (code := request(alpha, disk, "GET", f"/gone/any/{path}")) != 503:
            raise Exception(f"a missing disk answered {code}")

with subtest("a login token is all that Jotta takes"):
    conf = "/var/lib/tsrestic/rclone.conf"
    server.wait_until_succeeds(f"grep refresh_token {conf}")
    server.succeed(f"stat -c '%U %a' {conf} | grep -x 'restic 600'")
    server.fail(f"journalctl -u tsrestic | grep {token}", f"grep {token} {conf}")

with subtest("a real client backs up, checks and restores"):
    alpha.succeed("mkdir -p /data && head -c 10M /dev/urandom >/data/file")
    alpha.succeed(f"{main} backup /data", "echo more >/data/more", f"{main} backup /data")
    alpha.succeed(f"{main} check --read-data", f"{main} snapshots | grep '2 snapshots'")
    alpha.succeed(
        f"{main} restore latest --verify --target /restored",
        "diff -r /data /restored/data",
    )

with subtest("a restore over a bad path, with the patched TCP"):
    # TODO(gvisor-patches): only a patch has this name, and Tailscale turns RACK off.
    process = "/proc/$(systemctl show -P MainPID tsrestic)"
    server.succeed(
        f"grep -qa sackedOutsideRecovery {process}/exe",
        f"grep -qzx TS_NETSTACK_ENABLE_RACK=true {process}/environ",
        # The jitter reorders. It loses many packets at once, as the server sends them so.
        "tc qdisc add dev eth1 root netem limit 100000 delay 15ms 1ms loss 1%",
    )
    dropped = "tc -s qdisc show dev eth1 | grep -E 'dropped [1-9]'"
    for i in range(10):
        alpha.succeed(
            # Far more than it takes: only a hang fails, not a slow machine.
            f"timeout 300 {main} --no-cache restore latest --verify --target /bad-path{i}",
            f"diff -r /data /bad-path{i}/data",
        )
        # The packets are few and large, so one restore may get through without a loss.
        if server.execute(dropped)[0] == 0:
            break
    server.succeed(dropped, "tc qdisc del dev eth1 root")

with subtest("request table"):
    for body in ("stored", "a lock"):
        typ = "locks" if body == "a lock" else "data"
        code = request(alpha, disk, "POST", f"/disk/main/{typ}/{name(body)}", body)
        if code != 200:
            raise Exception(f"upload of {typ} answered {code}")

    before = files()
    stored, new = name("stored"), name("new")
    table = [
        (200, "GET", "/disk/main/config"),
        (200, "HEAD", "/disk/main/config"),
        (200, "GET", "/disk/main/data/"),
        (200, "GET", f"/disk/main/data/{stored}"),
        (200, "HEAD", f"/disk/main/data/{stored}"),
        (404, "GET", f"/disk/main/data/{new}"),
        (200, "POST", f"/disk/main/data/{stored}", "stored"),
        (403, "POST", f"/disk/main/data/{stored}", "STORED"),
        (403, "POST", f"/disk/main/data/{stored}", "longer than before"),
        (400, "POST", f"/disk/main/data/{new}", "wrong"),
        (403, "DELETE", f"/disk/main/data/{stored}"),
        (403, "DELETE", "/disk/main/config"),
        (403, "POST", "/disk/main/config", "new"),
        (403, "POST", f"/disk/main/keys/{new}", "new"),
        (403, "PUT", f"/disk/main/data/{new}", "new"),
        (403, "POST", "/disk/main/?create=true", ""),
        (400, "POST", "/disk/main/?create=false", ""),
        (400, "DELETE", "/disk/main/"),
        (400, "DELETE", f"/disk/main/locks/../data/{stored}"),
        (400, "DELETE", f"/disk/main/locks/..%2fdata%2f{stored}"),
        (400, "DELETE", f"/disk/main//data/{stored}"),
        (400, "GET", "/disk/main/config?x"),
        (404, "GET", "/disk/missing/config"),
        (404, "GET", "/disk/missing/snapshots/"),
        (403, "POST", f"/disk/missing/data/{new}", "new"),
        (403, "GET", "/unknown/main/config"),
        (400, "GET", "/main/config"),
    ]
    for want, method, path, *body in table:
        code = request(alpha, disk, method, path, *body)
        if code != want:
            raise Exception(f"{method} {path} answered {code}, not {want}")
    code = request(alpha, disk, "GET", "/disk/main/data/", accept="")
    if code != 400:
        raise Exception(f"list v1 answered {code}")
    chunked = ["Transfer-Encoding: chunked"]
    code = request(alpha, disk, "POST", f"/disk/main/data/{new}", "new", chunked)
    if code != 411:
        raise Exception(f"no length answered {code}")
    if files() != before:
        raise Exception("a refused request changed something")

    lock = f"/disk/main/locks/{name('a lock')}"
    codes = [request(alpha, disk, m, lock) for m in ("DELETE", "DELETE", "GET")]
    if codes != [200, 200, 404]:
        raise Exception(f"deleting a lock answered {codes}")

with subtest("a dropped response"):
    address = disk.removeprefix("http://")
    alpha.succeed(
        f"systemd-run --unit lossy python3 {LOSSY} 8001 {address}:80 /run/lossy.flag"
    )
    alpha.wait_for_open_port(8001)
    alpha.succeed("touch /run/lossy.flag", "head -c 5M /dev/urandom >/data/dropped")
    r = "restic -r rest:http://127.0.0.1:8001/disk/main/"
    out = alpha.succeed(f"{r} backup /data 2>&1")
    alpha.succeed("test ! -e /run/lossy.flag")
    if "retrying" not in out:
        raise Exception(f"no retry: {out}")
    alpha.succeed(f"{r} check --read-data")

with subtest("one client cannot take every connection"):
    def refused():
        """How often, asked where no limit applies."""
        why = "too many connections from one client"
        return int(server.succeed(f"journalctl -u tsrestic | grep -c '{why}' || true"))

    # Fits in the buffer of the server, but not in that of the client.
    sha = alpha.succeed("head -c 900K /dev/urandom >/tmp/hog; sha256sum /tmp/hog").split()[0]
    path = f"/disk/main/data/{sha}"
    alpha.succeed(f"curl -fsS --data-binary @/tmp/hog {disk}{path}")
    # The server hears of the end of a connection after curl is gone.
    alpha.succeed("sleep 1")
    before = refused()
    alpha.succeed(f"systemd-run --unit hog python3 {HOG} {address} {path} 12")
    alpha.wait_until_succeeds("journalctl -u hog | grep 'all open'")
    if refused() != before:
        raise Exception("refused before there are too many")
    # The server closed them all by now, and they still count.
    alpha.succeed("sleep 5")
    alpha.fail(f"curl -s --max-time 5 {disk}/disk/main/config")
    if refused() == before:
        raise Exception("another reason to refuse")
    alpha.succeed("systemctl stop hog")
    wait_for_status(alpha, disk, "/disk/main/config", 200)

with subtest("metrics"):
    metrics = alpha.succeed(f"curl -fsS {disk}/metrics")
    if 'tsrestic_node_up{tailnet="alpha"} 1' not in metrics:
        raise Exception(f"not up: {metrics}")
    if (code := request(alpha, disk, "GET", "/debug/")) != 403:
        raise Exception(f"debug without admin: {code}")

with subtest("a restart needs no new key"):
    server.succeed("systemctl restart tsrestic")
    wait_for_status(alpha, disk, "/disk/main/config", 200)
    alpha.succeed(f"{main} backup /data")
    # The arrivals of each store are read at start, which logs in.
    server.wait_until_succeeds(
        "journalctl _SYSTEMD_INVOCATION_ID=$(systemctl show -P InvocationID tsrestic)"
        " | grep 'cannot read arrivals.*store=jotta'"
    )
    server.succeed("journalctl -u jotta | grep -c 'token spent' | grep -x 1")

with subtest("a kill during an upload"):
    # An upload that takes half a minute.
    sha = alpha.succeed("head -c 3M /dev/urandom >/tmp/kill; sha256sum /tmp/kill").split()[0]
    alpha.succeed(
        "systemd-run --unit kill curl -sS --limit-rate 100K"
        f" --data-binary @/tmp/kill -w 'status %{{http_code}}' {disk}/disk/main/data/{sha}"
    )
    server.wait_until_succeeds(f"ls /srv/alpha/main/data/{sha[:2]}/{sha}*")
    server.succeed("systemctl kill -s KILL tsrestic")
    alpha.wait_until_succeeds("! systemctl is-active kill")
    alpha.fail("journalctl -u kill | grep 'status 200'")
    # The client comes back with the same object.
    alpha.wait_until_succeeds(
        f"curl -fsS --data-binary @/tmp/kill {disk}/disk/main/data/{sha}"
    )
    alpha.succeed(f"curl -fsS {disk}/disk/main/data/{sha} | cmp - /tmp/kill")

    left = "find /srv/alpha/main/data -name '*.rest-server-temp*'"
    if len(server.succeed(left).split()) != 1:
        raise Exception("a kill leaves something else now: say so in the README")

with subtest("recovery exchanges the directory"):
    server.succeed(
        "cp -a /srv/alpha/main /srv/alpha/recovered",
        "mv --exchange -T /srv/alpha/recovered /srv/alpha/main",
    )
    new = name("exchanged")
    code = request(alpha, disk, "POST", f"/disk/main/data/{new}", "exchanged")
    if code != 200:
        raise Exception(f"needs a restart: {code}")
    server.succeed(f"test -e /srv/alpha/main/data/{new[:2]}/{new}")

with subtest("a disk that mounts late needs no restart"):
    server.succeed(
        "mkdir -p /srv/gone",
        "mount -t tmpfs -o mode=0700,uid=restic,gid=restic tmpfs /srv/gone",
    )
    for want, marker in ((503, "true"), (200, "touch /srv/gone/.tsrestic")):
        server.succeed(marker)
        code = request(alpha, disk, "POST", "/gone/any/?create=true", "")
        if code != want:
            raise Exception(f"{marker}: answered {code}, not {want}")
    server.succeed("umount /srv/gone")
    if (code := request(alpha, disk, "GET", "/gone/any/config")) != 503:
        raise Exception(f"without its disk: {code}")

with subtest("the old server reads the same files"):
    server.succeed("restic -r rest:http://localhost:8000/main/ backup /etc/hosts")
    alpha.succeed(f"{main} check --read-data")

pruned = "/srv/alpha/pruned"
SECRET = "nur-der-client"
r = f"RESTIC_PASSWORD={SECRET} restic -r rest:{disk}/disk/pruned/"
prune = f"tsrestic prune --password-file /root/password {disk}/disk"


def success():
    """The value of the metric for the last prune."""
    metric = 'tsrestic_prune_success{repo="pruned",store="disk",tailnet="alpha"} '
    metrics = alpha.succeed(f"curl -fsS {disk}/metrics").splitlines()
    return [int(m.removeprefix(metric)) for m in metrics if m.startswith(metric)]


def snapshots():
    return int(server.succeed(f"ls {pruned}/snapshots | wc -l"))


def client_lock():
    """A lock that makes a prune wait for as long as it is young."""
    server.succeed(f"sudo -u restic touch {pruned}/locks/{name('client')}")


def age_locks():
    server.succeed(f"touch -d '-36 min' {pruned}/locks/*")


def start_prune(unit):
    """As a timer of the client would, up to where the server waits for a lock."""
    client_lock()
    path = "--setenv=PATH=/run/current-system/sw/bin"
    alpha.succeed(f"systemd-run --unit {unit} {path} {prune}/pruned")
    alpha.wait_until_succeeds(f"journalctl -u {unit} | grep 'waiting for clients'")


with subtest("a prune that is refused, or has no undo"):
    alpha.succeed(f"install -m 0400 /dev/null /root/password; echo {SECRET} >/root/password")
    alpha.succeed(f"{r} init")
    for days in (9, 8):
        alpha.succeed(f"echo {days} >>/data/more")
        old_backup(alpha, r, "/data", days, pruned)
    alpha.succeed(f"echo now >>/data/more; {r} backup /data")

    before = files()
    for repo, why in (
        ("disk/main", "403 Forbidden: the server has no prune rules"),
        ("disk/missing", "403 Forbidden: the server has no prune rules"),
        ("disk/other", "403 Forbidden: action on the repository"),
        ("gone/any", "503 Service Unavailable"),
    ):
        out = alpha.fail(f"{prune.removesuffix('/disk')}/{repo} 2>&1")
        if why not in out:
            raise Exception(f"{repo}: {out}")
    if success() or runs():
        raise Exception("something started")

    out = alpha.fail(f"{prune}/pruned 2>&1")
    if "no undo: tank/alpha has no snapshot" not in out:
        raise Exception(f"unclear error: {out}")
    if success() != [0] or files() != before:
        raise Exception("a prune without an undo went on")

with subtest("the password of a prune is nowhere on the server"):
    server.succeed("zfs snapshot tank/alpha@undo")
    start_prune("leaves")
    find = f"grep -rqsF -D skip {SECRET}"
    server.fail(f"{find} /run /var /srv /tmp /etc")
    server.fail(f"journalctl | grep {SECRET}")

    out = alpha.fail(f"{prune}/pruned 2>&1")
    if "409 Conflict" not in out:
        raise Exception(f"a second prune: {out}")

with subtest("a client that leaves ends its prune"):
    alpha.succeed("systemctl stop leaves")
    server.wait_until_succeeds("journalctl -u tsrestic | grep 'prune failed.*the client is gone'")
    if snapshots() != 3:
        raise Exception("it went on")

with subtest("a server that is killed leaves a lock, which it removes at its next start"):
    start_prune("killed")
    # The kill must hit restic at work, whose lock is a file with content.
    age_locks()
    # wait_until_succeeds looks once a second, and the whole run takes a few.
    # It holds still for the look at what others can see of it, in which the
    # brackets keep grep from finding itself. The second look for the lock is for a
    # delete that was on its way.
    lock = f"find {pruned}/locks -type f -size +0 -not -name '*.*' | grep ."
    server.succeed(
        f"until {lock} && pkill -STOP -x .restic-wrapped &&"
        f" {{ sleep 1; {lock} || {{ pkill -CONT -x .restic-wrapped; false; }}; }};"
        " do sleep 0.02; done;"
        f" if grep -qas '{SECRET[:-1]}[{SECRET[-1]}]' /proc/[0-9]*/cmdline /proc/[0-9]*/environ;"
        " then exit 1; fi;"
        " systemctl kill -s KILL tsrestic",
        timeout=120,
    )
    alpha.wait_until_succeeds("systemctl show -P Result killed | grep -x exit-code")
    if snapshots() != 3:
        raise Exception("killed too late to prove a thing")

    wait_for_status(alpha, disk, "/disk/pruned/config", 200)
    if success():
        raise Exception("a restart keeps the metric now: say so in the README")
    server.wait_until_fails(f"ls {pruned}/locks | grep .")
    out = alpha.succeed(f"{prune}/pruned 2>&1", timeout=300)
    if not out.endswith("tsrestic: prune done\n"):
        raise Exception(f"another end: {out}")
    if success() != [1] or snapshots() != 1:
        raise Exception(f"after the next run: {success()}, {snapshots()} snapshots")
    server.fail(f"ls {pruned}/locks | grep .", "ls /run/tsrestic | grep .", "pgrep -x .restic-wrapped")
    alpha.succeed(f"{r} check --read-data", f"{r} backup /data")
    server.fail(f"{find} /run /var /srv /tmp /etc", f"journalctl | grep {SECRET}")

with subtest("nothing panicked"):
    server.fail("journalctl -u tsrestic | grep panic")

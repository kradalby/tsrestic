import base64

start_all()
alpha.wait_for_unit("headscale.service")
set_policy(
    alpha,
    allow("client", ["read", "append"], ["disk/main", "disk/missing", "disk/pruned", "gone/*"]),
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

with subtest("local.sock"):
    local = "/run/tsrestic/local.sock"
    as_reader = "sudo -u reader -E restic --no-cache"
    url = f"rest:http+unix://{local}:/alpha/disk/main/"
    server.succeed(f"{as_reader} -r {url} snapshots")
    before = files()
    out = server.fail(f"{as_reader} -r {url} forget latest 2>&1")
    if "403 Forbidden" not in out:
        raise Exception(f"unclear error: {out}")
    if files() != before:
        raise Exception("forget without a hold changed something")
    curl = f"curl -fsS --unix-socket {local} http://x/alpha/disk/main/config"
    server.succeed(f"sudo -u reader {curl}")
    out = server.fail(f"sudo -u nobody {curl} 2>&1")
    if "Permission denied" not in out and "Could not connect" not in out and "Failed to connect" not in out:
        raise Exception(f"not refused by its mode: {out}")

with subtest("a hold on local.sock"):
    new = name("during a hold")
    upload = ("POST", f"/disk/main/data/{new}", "during a hold")
    server.succeed(
        "systemd-run --unit hold --uid reader curl -fsSN -X POST"
        f" --unix-socket {local} http://x/-/hold/alpha/disk/main"
    )
    server.wait_until_succeeds("journalctl -u tsrestic | grep 'hold taken'")
    if (code := request(alpha, disk, *upload)) != 503:
        raise Exception(f"an upload during a hold answered {code}")
    server.succeed(f"{as_reader} -r {url} forget latest")

    server.succeed("systemctl kill -s KILL hold")
    server.wait_until_succeeds("journalctl -u tsrestic | grep 'hold ended'")
    server.fail(f"{as_reader} -r {url} forget latest")
    if (code := request(alpha, disk, *upload)) != 200:
        raise Exception(f"an upload after a hold answered {code}")

with subtest("one client cannot take every connection"):
    rejects = 'tsrestic_rejects_total{reason="client_connections",tailnet="alpha"}'

    def refused():
        """How often, asked where no limit applies."""
        metrics = server.succeed(f"curl -fsS --unix-socket {local} http://x/metrics")
        (line,) = [m for m in metrics.splitlines() if m.startswith(rejects)]
        return float(line.removeprefix(rejects))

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

unit = "tsrestic-prune-web"
pruned = "/srv/alpha/pruned"
unfinished = f"/var/lib/{unit}/unfinished"


def result(name="web"):
    """The metrics of the last prune, without the time."""
    out = server.succeed(f"cat /var/lib/textfile/tsrestic-prune-{name}.prom")
    return [line for line in out.splitlines() if line.startswith("tsrestic_prune_success")]


def success(value, store="disk", repo="pruned"):
    return [f'tsrestic_prune_success{{tailnet="alpha",store="{store}",repo="{repo}"}} {value}']


def snapshots():
    return int(server.succeed(f"ls {pruned}/snapshots | wc -l"))


def client_lock():
    """A lock that makes a prune wait for as long as it is young."""
    server.succeed(f"sudo -u restic touch {pruned}/locks/{name('client')}")


def age_locks():
    server.succeed(f"touch -d '-36 min' {pruned}/locks/*")


with subtest("a prune that fails starts once more, and no third time"):
    r = f"restic -r rest:{disk}/disk/pruned/"
    alpha.succeed(f"{r} init")
    for hours in (26, 25, 0):
        time = f"$(date -d '-{hours} hours' '+%F %T')"
        alpha.succeed(f'echo {hours} >>/data/more; {r} backup --time "{time}" /data')
    server.succeed("install -m 0400 /dev/null /root/pruned.password")
    server.succeed("echo geheim >/root/pruned.password")
    server.succeed(f"systemctl is-active {unit}.timer")

    before = files()
    for u, why in ((unit, "tsrestic: no undo: tank/alpha has no snapshot"), ("tsrestic-prune-gone", "tsrestic: no undo")):
        server.succeed(f"systemctl start --no-block {u}")
        server.wait_until_succeeds(f"systemctl show -P Result {u} | grep -x start-limit-hit")
        server.succeed(f"systemctl is-failed {u}")
        runs = int(server.succeed(f"journalctl -o cat -u {u} | grep -c '{why}'"))
        if runs != 2:
            raise Exception(f"{u} ran {runs} times")
        # Not even by its timer.
        server.fail(f"systemctl start {u}")
    if result() + result("gone") != success(0) + success(0, "gone", "any"):
        raise Exception(f"after failures: {result()} {result('gone')}")
    if files() != before:
        raise Exception("a prune without an undo changed something")

with subtest("a prune sees one repository, and nobody else its password"):
    server.succeed("zfs snapshot tank/alpha@undo", f"systemctl reset-failed {unit}")
    client_lock()
    server.succeed(f"systemctl start --no-block {unit}")
    server.wait_until_succeeds(f"journalctl -u {unit} | grep 'waiting for clients'")
    server.succeed(f"test -e {unfinished}")

    password = f"/run/credentials/{unit}.service/password"
    server.succeed(f"grep -x geheim {password}")
    server.fail(f"sudo -u restic cat {password}")
    pid = server.succeed(f"systemctl show -P MainPID {unit}").strip()
    if (seen := server.succeed(f"nsenter -t {pid} -m ls -A /srv/alpha").split()) != ["pruned"]:
        raise Exception(f"it sees {seen}")
    server.succeed(f"nsenter -t {pid} -n ip -o link | grep -c . | grep -x 1")
    serve = server.succeed("systemctl cat tsrestic; ls /run/credentials/tsrestic.service")
    if "password" in serve.lower():
        raise Exception(f"the server has a password: {serve}")

with subtest("a prune that is killed leaves a lock, which its next run removes"):
    # The kill must hit restic at work, whose lock is a file with content.
    age_locks()
    # wait_until_succeeds looks once a second, and the whole run takes a few.
    server.succeed(
        f"until find {pruned}/locks -type f -size +0 -not -name '*.*' | grep .; do sleep 0.02; done;"
        f" systemctl kill -s KILL {unit}",
        timeout=120,
    )
    server.wait_until_succeeds(f"systemctl show -P NRestarts {unit} | grep -x 1")
    if result() != success(0):
        raise Exception(f"after a kill: {result()}")
    server.succeed(f"test -n \"$(ls {pruned}/locks)\"")
    if snapshots() != 3:
        raise Exception("killed too late to prove a thing")
    age_locks()
    server.wait_until_succeeds(f"systemctl show -P ActiveState {unit} | grep -x inactive", timeout=180)
    if result() != success(1) or snapshots() != 1:
        raise Exception(f"after the next run: {result()}, {snapshots()} snapshots")
    server.fail(f"ls {pruned}/locks | grep .", f"test -e {unfinished}")
    alpha.succeed(f"{r} check --read-data", f"{r} backup /data")

with subtest("a power loss during a prune"):
    client_lock()
    server.succeed(f"systemctl reset-failed {unit}; systemctl start --no-block {unit}")
    server.wait_until_succeeds(f"test -e {unfinished}")
    server.succeed("zpool sync", "sync")
    server.crash()
    server.start()
    server.wait_for_unit("multi-user.target")
    server.succeed("zpool import tank", "systemctl start tsrestic")
    server.succeed(f"systemctl is-active {unit}-resume.timer")
    server.fail(f"systemctl is-active {unit}")
    server.wait_until_succeeds(f"systemctl show -P ActiveState {unit} | grep -x activating", timeout=300)
    server.wait_until_succeeds(f"journalctl -b -u {unit} | grep 'waiting for clients'")
    # Else it would start after each boot, if it is what brings the machine down.
    server.fail(f"test -e {unfinished}")
    age_locks()
    server.wait_until_succeeds(f"systemctl show -P ActiveState {unit} | grep -x inactive", timeout=180)
    if result() != success(1):
        raise Exception(f"after a power loss: {result()}")

with subtest("nothing panicked"):
    server.fail("journalctl -u tsrestic | grep panic")

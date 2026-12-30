import re

web = alpha  # the client on the machine of the first headscale
BOTH = ["read", "append"]


def restic(url, repo):
    # Without a cache, so that every read asks the server.
    return f"restic --no-cache -r rest:{url}/disk/{repo}/"


def denied(machine, command):
    """Fails for the right reason: the server said no."""
    # restic stops at a 403, and retries anything else for many minutes.
    out = machine.fail(f"timeout 60 {command} 2>&1")
    if "403 Forbidden" not in out:
        raise Exception(f"{command}: not refused by the server: {out}")


def expect(want, machine, url, method, path, *body):
    if (code := request(machine, url, method, path, *body)) != want:
        raise Exception(f"{machine.name}: {method} {path} answered {code}, not {want}")


def unchanged(before, root="/srv"):
    if (after := files(root)) != before:
        raise Exception(f"stored files changed from {before} to {after}")


def refused_by_cap():
    metrics = web.succeed(f"curl -fsS {disk}/metrics")
    found = re.search(
        r'^tsrestic_rejects_total\{reason="cap",tailnet="alpha"\} (\S+)$', metrics, re.M
    )
    if not found:
        raise Exception(f"no count of refusals: {metrics}")
    return float(found[1])


start_all()

ops = {"kradalby.no/cap/ops": [{"metrics": True}]}
web_grant = allow("client", [*BOTH, "prune"], ["disk/web"])
others = (grant("client", ops), allow("reader", ["read"], ["*/*"]))

for tailnet in (alpha, beta):
    tailnet.wait_for_unit("headscale.service")
set_policy(alpha, web_grant, *others)
set_policy(beta, allow("client", [*BOTH, "prune"], ["*/*"]), grant("client", ops))

# In the same order in both, so that both tailnets hand out the same addresses.
join(alpha, web, "client")
join(beta, beta, "client")
disk, other = start_server(alpha, beta)
join(alpha, reader, "reader")

# A repository of somebody else, for the denials.
local = "sudo -E -u restic restic --no-cache -r /srv"
server.succeed(f"{local}/alpha/db init", f"{local}/alpha/db backup /etc/hosts")

wait_for_status(web, disk, "/disk/web/config", 404)
wait_for_status(reader, disk, "/disk/db/config", 200)
wait_for_status(beta, other, "/disk/web/config", 404)

with subtest("allowed"):
    r = restic(disk, "web")
    web.succeed(f"{r} init")
    web.succeed("mkdir /data && head -c 5M /dev/urandom >/data/file", f"{r} backup /data")
    web.succeed("echo more >/data/more", f"{r} backup /data")
    web.succeed(f"{r} restore latest --verify --target /restored", "diff -r /data /restored/data")
    first, second = (s["id"] for s in json.loads(web.succeed(f"{r} snapshots --json")))
    web.succeed(f"{r} diff {first} {second} | grep -E '^\\+ +/data/more$'")

with subtest("other repo"):
    before = files()
    for command in ("snapshots", "restore latest --target /stolen", "backup /data", "init"):
        denied(web, f"{restic(disk, 'db')} {command}")
    denied(web, f"{restic(disk, 'unused')} init")
    for want, repo in ((403, "db"), (200, "web")):
        expect(want, web, disk, "GET", f"/disk/{repo}/config")
        expect(want, web, disk, "GET", f"/disk/{repo}/snapshots/")
    expect(403, web, disk, "POST", f"/disk/db/data/{name('object')}", "object")
    unchanged(before)
    expect(200, web, disk, "POST", f"/disk/web/data/{name('object')}", "object")
    reader.succeed(f"{restic(disk, 'db')} --no-lock snapshots | grep '1 snapshots'")

with subtest("no delete"):
    r = restic(disk, "web")
    # Else a forget with nothing to do would pass for a refused one.
    web.succeed(f"{r} forget --keep-last 1 --dry-run | grep 'remove 1 snapshots'")
    before = files()
    denied(web, f"{r} forget --keep-last 1 --prune")
    denied(web, f"{r} forget {first}")
    expect(403, web, disk, "DELETE", f"/disk/web/data/{name('object')}")
    unchanged(before)
    web.succeed(f"{r} check --read-data", f"{r} snapshots | grep '2 snapshots'")

with subtest("read only"):
    r = restic(disk, "web")
    lock = f"/disk/web/locks/{name('a lock')}"
    reader.succeed(f"{r} restore {second} --no-lock --target /restored")
    if web.succeed("sha256sum </data/file") != reader.succeed("sha256sum </restored/data/file"):
        raise Exception("restored something else")

    before = files()
    denied(reader, f"{r} backup /etc/hosts")
    denied(reader, f"{restic(disk, 'unused')} init")
    expect(403, reader, disk, "POST", f"/disk/web/data/{name('reader')}", "reader")
    # Only now, because restic stops at a lock that it cannot read.
    expect(200, web, disk, "POST", lock, "a lock")
    expect(403, reader, disk, "DELETE", lock)
    unchanged(before)
    expect(200, reader, disk, "GET", lock)
    expect(200, web, disk, "DELETE", lock)
    web.succeed(f"{r} backup /etc/hosts")

with subtest("second tailnet"):
    # Only the tailnet tells these two clients apart.
    addresses = [m.succeed("tailscale ip -4").strip() for m in (web, beta)]
    if disk != other or len(set(addresses)) != 1:
        raise Exception(f"different addresses: {disk} {other} {addresses}")

    before = files("/srv/alpha")
    r = restic(other, "web")
    beta.succeed(f"{r} init", f"{r} backup /etc/hosts")
    beta.succeed(f"{r} restore latest --target /restored", "cmp /etc/hosts /restored/etc/hosts")
    server.succeed("test -e /srv/beta/web/config")
    unchanged(before, "/srv/alpha")

    for machine, url in ((web, disk), (beta, other)):
        for found in (
            machine.succeed(f"{restic(url, 'web')} snapshots --json"),
            server.succeed(f"{local}/{machine.name}/web snapshots --json"),
        ):
            if {s["hostname"] for s in json.loads(found)} != {machine.name}:
                raise Exception(f"{machine.name} has snapshots of another tailnet: {found}")
    expect(404, beta, other, "GET", "/disk/db/config")
    expect(200, reader, disk, "GET", "/disk/db/config")

    # Its policy grants ops too, but the server does not offer them there.
    expect(400, beta, other, "GET", "/metrics")
    metrics = web.succeed(f"curl -fsS {disk}/metrics")
    for tailnet in ("alpha", "beta"):
        if f'tsrestic_node_up{{tailnet="{tailnet}"}} 1' not in metrics:
            raise Exception(f"{tailnet} is not up: {metrics}")

with subtest("prune"):
    for machine in (web, reader, beta):
        machine.succeed("echo geheim >/tmp/password")
    web.succeed("curl -fsSk https://127.0.0.1:15000/roots/0 >/tmp/roots.pem")
    web.succeed("cat /tmp/roots.pem >/tmp/shared/roots.pem")
    reader.succeed("cp /tmp/shared/roots.pem /tmp/roots.pem")

    def prune(url, repo, roots="/tmp/roots.pem"):
        env = f"SSL_CERT_FILE={roots}"
        return f"{env} timeout 120 tsrestic prune --password-file /tmp/password {url}/disk/{repo} 2>&1"

    # The first call makes the certificate, and backups work with it too.
    web.wait_until_succeeds(f"curl -fsS --cacert /tmp/roots.pem {SECURE}/disk/web/config")

    before = files()
    for machine, url, repo, why in (
        (web, SECURE, "db", "403 Forbidden: action on the repository"),
        (reader, SECURE, "db", "403 Forbidden: action on the repository"),
        (reader, SECURE, "web", "403 Forbidden: action on the repository"),
        (web, disk, "web", "403 Forbidden: a prune needs https"),
        # Here the control server gives no certificate.
        (beta, other, "web", "403 Forbidden: a prune needs https"),
        (beta, "https://restic.tailnet", "web", "tls: "),
    ):
        out = machine.fail(prune(url, repo))
        if why not in out:
            raise Exception(f"{machine.name}, {url}, {repo}: {out}")
    why = "TLS handshake error.*does not support getting TLS certs"
    server.succeed(f"journalctl -u tsrestic | grep '{why}'")
    out = web.fail(prune(SECURE, "web", roots="/dev/null"))
    if "unknown authority" not in out:
        raise Exception(f"a server that nobody vouches for: {out}")
    if runs() != 0:
        raise Exception("something started")
    unchanged(before)
    beta.succeed(f"{restic(other, 'web')} backup /etc/hosts")

    r = restic(disk, "web")
    old_backup(web, r, "/etc/hosts", 8, "/srv/alpha/web")
    old = json.loads(web.succeed(f"{r} snapshots --json"))
    out = web.succeed(prune(SECURE, "web"))
    if not out.endswith("tsrestic: prune done\n") or runs() != 1:
        raise Exception(f"another end: {out}")
    left = json.loads(web.succeed(f"{r} snapshots --json"))
    if len(left) != len(old) - 1:
        raise Exception(f"{len(old)} snapshots before, {len(left)} after")
    web.succeed(f"{r} check --read-data")

with subtest("typo"):
    # Beside a good grant, because the bad one may be meant to restrict it.
    typo = grant("client", {CAP: [{"action": ["read"], "repos": ["disk/web"]}]})
    set_policy(alpha, web_grant, typo, *others)
    wait_for_status(web, disk, "/disk/web/config", 403)
    refused = refused_by_cap()
    expect(403, web, disk, "GET", "/disk/web/config")
    if refused_by_cap() != refused + 1:
        raise Exception("a malformed grant is not counted")
    denied(web, f"{restic(disk, 'web')} snapshots")
    server.succeed("journalctl -u tsrestic | grep 'malformed capability value.*repos'")
    expect(200, reader, disk, "GET", "/disk/web/config")

    set_policy(alpha, web_grant, *others)
    wait_for_status(web, disk, "/disk/web/config", 200)

with subtest("grant ends"):
    web.succeed(
        "cat >/tmp/watch.py <<'EOF'\n"
        "import http.client, sys, time\n"
        "c = http.client.HTTPConnection(sys.argv[1], timeout=20)\n"
        "c.connect()\n"
        "port, last = c.sock.getsockname(), None\n"
        "while last != 403:\n"
        "    c.request('GET', '/disk/web/config')\n"
        "    r = c.getresponse(); r.read()\n"
        "    assert c.sock and c.sock.getsockname() == port, 'a new connection'\n"
        "    if r.status != last: print('status', r.status)\n"
        "    last = r.status\n"
        "    time.sleep(0.1)\n"
        "EOF"
    )
    web.succeed(
        f"systemd-run --unit watch python3 -u /tmp/watch.py {disk.removeprefix('http://')}"
    )
    web.wait_until_succeeds("journalctl -u watch | grep 'status 200'", timeout=60)
    # The grant of ops keeps the port open, so only the capability is gone.
    set_policy(alpha, *others)
    web.wait_until_succeeds("journalctl -u watch | grep 'status 403'", timeout=60)
    denied(web, f"{restic(disk, 'web')} snapshots")
    expect(200, reader, disk, "GET", "/disk/web/config")
    expect(200, beta, other, "GET", "/disk/web/config")

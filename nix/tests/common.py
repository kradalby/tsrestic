import hashlib
import json
import shlex

LIST = "application/vnd.x.restic.rest.v2"


def grant(client, app):
    """An app opens no port, so each grant also has ip, as in production."""
    ip = ["tcp:80", "tcp:443"]
    return {"src": [f"tag:{client}"], "dst": ["tag:server"], "ip": ip, "app": app}


def allow(client, action, repo):
    return grant(client, {CAP: [{"action": action, "repo": repo}]})


def set_policy(tailnet, *grants):
    tags = ("tag:server", "tag:client", "tag:reader")
    policy = {"tagOwners": {tag: [] for tag in tags}, "grants": grants}
    tailnet.succeed(f"echo {shlex.quote(json.dumps(policy))} >/tmp/policy.json")
    tailnet.succeed("headscale policy set /tmp/policy.json")


def join(tailnet, machine, tag):
    key = tailnet.succeed(f"hs-authkey tag:{tag}").strip()
    # hs-join knows only a headscale with that name.
    machine.succeed(
        "systemctl start tailscaled",
        f"tailscale up --timeout=60s --login-server http://{tailnet.name} --auth-key {key}",
    )


def start_server(*tailnets):
    """Starts the service in the tailnets and returns its URL in each."""
    for tailnet in tailnets:
        server.succeed(f"sudo -u restic touch /srv/{tailnet.name}/.tsrestic")
        # Single use, as in production.
        key = tailnet.succeed("hs-authkey tag:server --reusable=false").strip()
        server.succeed(f"install -m 0400 /dev/null /root/{tailnet.name}.key")
        server.succeed(f"echo {key} >/root/{tailnet.name}.key")
    server.succeed("systemctl start tsrestic")
    return [
        f"http://{t.wait_until_succeeds('tailscale ip -4 restic').strip()}"
        for t in tailnets
    ]


def runs():
    """How many prunes the server has started."""
    return int(server.succeed("journalctl -u tsrestic | grep -c 'prune asked for' || true"))


def files(root="/srv"):
    """Every stored file but locks, with its size and time."""
    return server.succeed(
        f"find {root} -type f -not -path '*/locks/*' -printf '%P %s %T@\\n' | sort"
    )


def request(machine, url, method, path, body=None, headers=(), accept=LIST):
    """Sends one request as it is written and returns the status."""
    args = ["curl", "-s", "-o", "/tmp/answer", "-w", "%{http_code}", "--path-as-is"]
    args += ["--max-time", "20", "-X", method]
    for h in (f"Accept: {accept}", *headers):
        args += ["-H", h]
    if method == "HEAD":
        args += ["--head"]
    if body is not None:
        args += ["--data-binary", body]
    return int(machine.succeed(shlex.join([*args, url + path])))


def wait_for_status(machine, url, path, want):
    """Waits until a new grant or policy has reached the server."""
    machine.wait_until_succeeds(
        f"curl -s -o /dev/null -w '%{{http_code}}' {url}{path} | grep -x {want}",
        timeout=60,
    )


def old_backup(client, command, path, days, repo):
    """Makes a backup of path that is some days old. restic in command is on repo."""
    client.succeed(f'{command} backup --time "$(date -d "-{days} days" "+%F %T")" {path}')
    # Else the server doubts it, because it has just arrived.
    server.succeed(f"touch -d '-{days} days' {repo}/snapshots/$(ls -t {repo}/snapshots | head -n 1)")


def name(content):
    return hashlib.sha256(content.encode()).hexdigest()

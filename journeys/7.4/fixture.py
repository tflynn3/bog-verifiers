"""Deterministic OpenSSH, Linux audit, and background lines for 7.4."""

from datetime import datetime, timedelta, timezone

T = datetime(2026, 1, 2, tzinfo=timezone.utc)
ROWS = 48_000
CLASSES = (3002, 1007, 3001)


def timestamp(ms):
    return (T + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").removesuffix("+00:00") + "Z"


def address(x, subnet=0):
    return f"10.{subnet}.{x // 256}.{x % 256}"


def event_row(kind, ms, serial, x, ip, actor, command, *, clock, host, port, epoch):
    fields = {"class_uid": CLASSES[kind], "src_endpoint.ip": ip, "status_id": 1}
    if kind == 0:
        line = f"Jan 2 {clock} {host} sshd[{serial}]: Accepted publickey for u{x} from {ip} port {port} ssh2"
        fields["user.name"] = f"u{x}"
    elif kind == 1:
        line = f"""type=USER_CMD msg=audit({epoch}.000:{serial}): auid={actor} msg='cmd="{command}" addr={ip} res=success'"""
        fields.update({"activity_id": 1, "actor.user.uid": str(actor), "process.cmd_line": command})
    else:
        line = f"type=ADD_USER msg=audit({epoch}.000:{serial}): auid={actor} msg='id={x} addr={ip} res=success'"
        fields.update({"activity_id": 1, "actor.user.uid": str(actor), "user.uid": str(x)})
    return {"ts": timestamp(ms), "line": line}, fields


def mixed_row(i):
    j, kind = divmod(i, 6)
    x = 7919 * j % 65536
    ip = address(x)
    port = 1024 + x % 60000
    clock = (T + timedelta(milliseconds=i)).strftime("%H:%M:%S")
    if kind < 3:
        actor = x % 257 if kind == 2 else x
        return event_row(kind, i, i, x, ip, actor, f"stat /srv/{x}/cache", clock=clock,
                         host=f"edge{x % 127}", port=port, epoch=1767312000 + i // 1000)
    if kind == 3:
        line = f'{ip} - - [02/Jan/2026:{clock} +0000] "GET /api/v2/{x}?trace={i} HTTP/1.1" 200 {port}'
    elif kind == 4:
        line = f"Jan 2 {clock} host{x % 71} systemd[{port}]: Started worker@{x}.service"
    else:
        line = f"level=info svc=worker shard={x % 73} task={i} elapsed_ms={port % 4096}"
    return {"ts": timestamp(i), "line": line}, {}


def comparison_row(i):
    j, kind = divmod(i, 3)
    x = 7919 * j % 65536
    actor = x % 257 if kind == 2 else x
    return event_row(kind, i, i, x, address(x), actor, f"stat /srv/{x}", clock="00:00:00",
                     host=f"edge{x % 127}", port=1024 + x % 60000, epoch=1767312000)


def migration_row(i, *, late=False, reserved=False):
    j, kind = divmod(i, 3)
    return event_row(kind, i + (48_000 if late else 0), i + (48_000 if reserved else 0),
                     j, address(j), j, f"stat /srv/{j}", clock="00:00:00",
                     host="edge", port=22, epoch=1767312000)

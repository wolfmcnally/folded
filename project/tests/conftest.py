"""Isolated native-wire and machine-server fixtures; never call the installed harnesses."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
import uvicorn
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import unix_serve

from folded.client import rpc
from folded.machine import Machine
from folded.native import Native
from folded.service import Service, create_app

FAKE_CLAUDE = r"""#!PYTHON
import fcntl,json,os,sys,time
from pathlib import Path
from uuid import uuid4
root=Path(os.environ['CLAUDE_CONFIG_DIR'])
state=root/'fake-state.json'
if not state.is_file():
    raise SystemExit('Only an isolated fake Claude is available in these tests')
args=sys.argv[1:]
with (root/'fake-state.lock').open('a+') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX)
 data=json.loads(state.read_text());data['calls'].append(args)
 output='';code=0
 if args[:1]==['agents']:
  if data.get('agents_error'):output='unavailable';code=2
  else:
   output=json.dumps(data['agents'])
   linger=data.get('lingering')
   if linger:
    linger[1]-=1
    if linger[1]<=0:
     next(r for r in data['agents'] if r['id']==linger[0]).pop('pid',None);data.pop('lingering')
   pending_stamp=data.pop('launch_stamp_pending',None)
   if pending_stamp:
    row=next(r for r in data['agents'] if r['id']==pending_stamp)
    row['startedAt']+=582
   pending=data.pop('launch_pid_pending',None)
   if pending:
    row=next(r for r in data['agents'] if r['id']==pending)
    row['pid']=100001
    if data.get('delayed_launch_stamp'):data['launch_stamp_pending']=pending
    else:row['startedAt']+=582
    if data.get('substitute_launch_session'):row['sessionId']=str(uuid4())
 elif '--bg' in args:
  resume='--resume' in args
  sid=args[args.index('--resume')+1] if resume else str(uuid4())
  if resume and data.get('copy_resume'):
   sid=str(uuid4());output='note: native session was copied\n'
  existing=next((r for r in data['agents'] if r.get('sessionId')==sid),None)
  row=existing or {'sessionId':sid,'id':uuid4().hex[:8], 'startedAt':time.time_ns()//1000000,
                  'cwd':os.getcwd(),'kind':'background','pid':100000+len(data['agents'])}
  row.update(state='working',status='idle')
  if '--name' in args:row['name']=args[args.index('--name')+1]
  if 'launch_pid' in data:row['pid']=data['launch_pid']
  if data.get('delayed_launch_pid') and not existing:
   row['pid']=None;data['launch_pid_pending']=row['id']
  data['agents']=[r for r in data['agents'] if r.get('sessionId')!=sid]+[row]
  transcript=root/'projects'/'p'/(sid+'.jsonl');transcript.parent.mkdir(parents=True,exist_ok=True)
  with transcript.open('a') as handle:
   handle.write(json.dumps({'type':'user','sessionId':sid,'uuid':str(uuid4()),
       'message':{'role':'user','content':args[-1]}})+'\n')
  output+='backgrounded · '+row['id']
 elif args[:1]==['stop']:
  row=next((r for r in data['agents'] if r.get('id')==args[1]),None)
  if row is None:code=2
  else:
   row.update(state='stopped');row.pop('status',None)
   if data.get('stop_linger_reads'):data['lingering']=[row['id'],data['stop_linger_reads']]
   else:row.pop('pid',None)
   if data.get('stop_job_stamp'):row['startedAt']=data['stop_job_stamp']
   row.update(data.get('post_stop',{}))
   if data.get('duplicate_stop_row'):data['agents'].append(dict(row))
   if data.get('agents_error_after_stop'):data['agents_error']=True
 elif args[:1]==['respawn']:
  row=next((r for r in data['agents'] if r.get('id')==args[1]),None)
  if row is None:code=2
  else:row.update(state='working',pid=100001,status='idle',startedAt=row['startedAt']+1000)
 else:code=3;output='unsupported fake invocation'
 state.write_text(json.dumps(data))
 print(output)
 raise SystemExit(code)
"""


_FAKE_CLAUDE_SCRIPT = FAKE_CLAUDE.replace("#!PYTHON", "#!" + sys.executable, 1)
_HARNESS_PEER_TEXT = Path(__file__).with_name("harness_peer.py").read_text()
_HARNESS_PEER_SHA256 = hashlib.sha256(_HARNESS_PEER_TEXT.encode()).hexdigest()
_HARNESS_CLI_GUARD_TEXT = (
    "#!/usr/bin/env python3\nraise SystemExit('CLI entrypoint must not be executed by Folded')\n"
)
_HARNESS_CLI_GUARD_SHA256 = hashlib.sha256(_HARNESS_CLI_GUARD_TEXT.encode()).hexdigest()
_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
_PYTHON_SHA256 = hashlib.sha256(Path(sys.executable).read_bytes()).hexdigest()
_HARNESS_STUB_FILES = (
    "harness_runtime.py",
    "harness_api.py",
    "harness_core.py",
    "harness_worker.py",
    "harness_storage.py",
    "harness_providers.py",
    "harness_controls.py",
    "harness_maintenance.py",
    "harness_proxy.py",
    "harness_lock.py",
    "harness_agy.py",
    "harness_agy_acp.py",
    "harness_agy_store.py",
    "harness_grok.py",
    "harness_grok_acp.py",
    "harness_grok_store.py",
    "requirements.txt",
)
_BASE_ARTIFACT_HASHES = {
    "harness": _HARNESS_CLI_GUARD_SHA256,
    "harness_library.py": _HARNESS_PEER_SHA256,
    **{filename: _EMPTY_SHA256 for filename in _HARNESS_STUB_FILES},
}


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    codex = home / ".codex"
    claude = home / ".claude"
    codex.mkdir()
    (claude / "projects").mkdir(parents=True)
    (claude / "fake-state.json").write_text('{"agents": [], "calls": []}')
    binary = tmp_path / "bin"
    binary.mkdir()
    command = binary / "claude"
    command.write_text(_FAKE_CLAUDE_SCRIPT)
    command.chmod(0o755)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CODEX_HOME", str(codex))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude))
    monkeypatch.setenv("PATH", str(binary) + os.pathsep + os.environ["PATH"])
    harness = tmp_path / "harness-artifact"
    harness.mkdir()
    (harness / "harness").write_text(_HARNESS_CLI_GUARD_TEXT)
    (harness / "harness_library.py").write_text(_HARNESS_PEER_TEXT)
    for filename in _HARNESS_STUB_FILES:
        (harness / filename).write_text("")
    profile = {
        "protocol": "harness.v1",
        "python": sys.executable,
        "python_sha256": _PYTHON_SHA256,
        "root": str(harness),
        "entrypoint": str(harness / "harness"),
        "sha256": dict(_BASE_ARTIFACT_HASHES),
        "qualified_features": {vendor: ["shared_revival"] for vendor in ("claude", "codex")},
        "qualified_operations": {
            vendor: ["observe", "deliver", "reconcile", "trace", "snapshot"]
            for vendor in ("claude", "codex")
        },
    }
    create = Machine.create.__func__

    def create_with_profile(cls, path):
        machine = create(cls, path)
        (machine.root / "harness.json").write_text(json.dumps(profile))
        return machine

    monkeypatch.setattr(Machine, "create", classmethod(create_with_profile))
    return SimpleNamespace(
        home=home, codex=codex, claude=claude, command=command, harness=harness, profile=profile
    )


class FakeClaude:
    def __init__(self, root: Path, command: Path, sockets: Path):
        self.root, self.command, self.sockets = root, command, sockets
        (root / "projects" / "p").mkdir(parents=True)
        (root / "sessions").mkdir()
        (root / "work").mkdir()
        (root / "fake-state.json").write_text(json.dumps({"agents": [], "calls": []}))
        self.frames = []
        self.listeners = []
        self.counter = 0

    @contextlib.contextmanager
    def state(self):
        with (self.root / "fake-state.lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            value = json.loads((self.root / "fake-state.json").read_text())
            yield value
            (self.root / "fake-state.json").write_text(json.dumps(value))

    def calls(self):
        with self.state() as value:
            return value["calls"][:]

    def route(self):
        return {"cwd": str(self.root / "work")}

    def native(self, machine: Machine):
        return Native(machine, claude_command=str(self.command), claude_config=self.root)

    def record(self, session: str, payload: str, *, kind: str = "user"):
        path = self.root / "projects" / "p" / (session + ".jsonl")
        with path.open("a") as handle:
            handle.write(
                json.dumps(
                    {
                        "type": kind,
                        "sessionId": session,
                        "uuid": str(uuid4()),
                        "message": {"role": kind, "content": payload},
                    }
                )
                + "\n"
            )

    def saved(self, session: str):
        self.record(session, "A prior native conversation item")

    def live(self, session: str, *, hold: bool = False):
        self.saved(session)
        self.counter += 1
        pid = 100000 + self.counter
        row = {
            "sessionId": session,
            "id": uuid4().hex[:8],
            "pid": pid,
            "startedAt": self.counter,
            "cwd": str(self.root / "work"),
            "kind": "background",
            "state": "working",
            "status": "idle",
        }
        with self.state() as state:
            state["agents"] = [r for r in state["agents"] if r.get("sessionId") != session] + [row]
        path = self.sockets / (uuid4().hex[:10] + ".sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(path))
        listener.listen()
        listener.settimeout(0.1)
        done = threading.Event()

        def receive():
            while not done.is_set():
                try:
                    connection, _ = listener.accept()
                except TimeoutError:
                    continue
                except OSError:
                    return
                with connection:
                    connection.settimeout(1)
                    raw = b""
                    while not raw.endswith(b"\n"):
                        chunk = connection.recv(65536)
                        if not chunk:
                            break
                        raw += chunk
                    if raw:
                        frame = json.loads(raw)
                        self.frames.append(frame)
                        if not hold:
                            self.record(session, frame["message"]["content"])

        thread = threading.Thread(target=receive, daemon=True)
        thread.start()
        (self.root / "sessions" / (str(pid) + ".json")).write_text(
            json.dumps({"pid": pid, "sessionId": session, "messagingSocketPath": str(path)})
        )
        self.listeners.append((listener, done, thread))
        return row

    def close(self):
        for listener, done, thread in self.listeners:
            done.set()
            listener.close()
            thread.join(timeout=2)
            assert not thread.is_alive(), "ISOLATED NATIVE LISTENER DID NOT STOP"


@pytest.fixture
def fake_claude(tmp_path, isolated_environment):
    instances = []
    with tempfile.TemporaryDirectory(prefix="f2c-", dir="/tmp") as short:

        def make():
            fake = FakeClaude(
                tmp_path / ("claude-" + str(len(instances))),
                isolated_environment.command,
                Path(short),
            )
            instances.append(fake)
            return fake

        yield make
        for fake in instances:
            fake.close()


class FakeCodex:
    def __init__(self, path: Path):
        self.path = path
        self.session_id = str(uuid4())
        self.loaded = {self.session_id}
        # Native Codex0.166 materializes a named empty thread before first input.
        self.persisted = {self.session_id}
        self.items = {}
        self.frames = []
        self.queues = []
        self.confirm = True
        self.approval = False
        # Methods answered with a JSON-RPC error, to inject failures after thread/start.
        self.refuse = set()
        self.starve = False
        self.page_size = 100
        self.effective_override = {}
        self.queue_gate = None
        self.queue_entered = threading.Event()
        self.active_queues = 0
        self.maximum_queues = 0
        self.guard = threading.Lock()
        self.threads = []
        self.server = None
        self.worker = None

    def user_item(self, session: str, text: str):
        self.items.setdefault(session, []).append(
            {
                "turnId": str(uuid4()),
                "item": {
                    "type": "userMessage",
                    "id": str(uuid4()),
                    "content": [{"type": "text", "text": text, "text_elements": []}],
                },
            }
        )

    def handle(self, connection):
        try:
            while True:
                raw = connection.recv(timeout=2)
                value = json.loads(raw)
                self.frames.append(value)
                if "method" not in value:
                    continue
                method, params = value["method"], value.get("params", {})
                if "id" not in value:
                    continue
                if self.starve:
                    until = time.monotonic() + 1
                    while time.monotonic() < until:
                        connection.send(
                            json.dumps({"method": "thread/status/changed", "params": {}})
                        )
                        time.sleep(0.005)
                    continue
                if method in self.refuse:
                    connection.send(
                        json.dumps({"id": value["id"], "error": {"code": -32000, "message": "x"}})
                    )
                    continue
                if method == "initialize":
                    result = {"userAgent": "isolated-native-fake"}
                elif method == "thread/loaded/list":
                    result = {"data": sorted(self.loaded), "nextCursor": None}
                elif method in {"thread/read", "thread/resume"}:
                    if method == "thread/resume":
                        self.loaded.add(params["threadId"])
                    result = {
                        "thread": {
                            "id": params["threadId"],
                            "turns": [],
                            "status": {"type": "idle"},
                        }
                    }
                elif method == "thread/start":
                    session = str(uuid4())
                    self.loaded.add(session)
                    # Codex0.166 ThreadStartResponse reports the applied posture first-party.
                    sandbox = {"read-only": {"type": "readOnly", "networkAccess": False}}.get(
                        params.get("sandbox"), {"type": "workspaceWrite", "networkAccess": False}
                    )
                    result = {
                        "thread": {"id": session},
                        "model": params.get("model") or "default-model",
                        "modelProvider": "openai",
                        "reasoningEffort": (params.get("config") or {}).get(
                            "model_reasoning_effort", "medium"
                        ),
                        "sandbox": sandbox,
                        "approvalPolicy": params.get("approvalPolicy") or "on-request",
                        **self.effective_override,
                    }
                elif method == "thread/name/set":
                    self.persisted.add(params["threadId"])
                    result = {}
                elif method == "thread/queue/add":
                    with self.guard:
                        self.active_queues += 1
                        self.maximum_queues = max(self.maximum_queues, self.active_queues)
                    self.queues.append(params)
                    self.queue_entered.set()
                    if self.queue_gate:
                        assert self.queue_gate.wait(timeout=10), "TEST QUEUE GATE WAS NOT RELEASED"
                    if self.confirm:
                        self.user_item(params["threadId"], params["input"][0]["text"])
                    with self.guard:
                        self.active_queues -= 1
                    if self.approval:
                        connection.send(
                            json.dumps(
                                {
                                    "id": "native-approval",
                                    "method": "item/commandExecution/requestApproval",
                                    "params": {"threadId": params["threadId"]},
                                }
                            )
                        )
                    result = {
                        "queuedSubmission": {
                            "id": str(uuid4()),
                            "clientUserMessageId": params["clientUserMessageId"],
                            "input": params["input"],
                        }
                    }
                elif method == "thread/items/list":
                    offset = int(params.get("cursor") or 0)
                    values = list(reversed(self.items.get(params["threadId"], [])))
                    result = {
                        "data": values[offset : offset + self.page_size],
                        "nextCursor": str(offset + self.page_size)
                        if offset + self.page_size < len(values)
                        else None,
                    }
                elif method == "thread/turns/list":
                    result = {
                        "data": [{"id": "exact-active-turn", "status": "inProgress", "items": []}]
                    }
                elif method == "turn/interrupt":
                    result = {}
                elif method == "thread/unsubscribe":
                    self.loaded.discard(params["threadId"])
                    result = {}
                else:
                    connection.send(
                        json.dumps(
                            {
                                "id": value["id"],
                                "error": {"code": -32601, "message": "Unknown native method"},
                            }
                        )
                    )
                    continue
                connection.send(json.dumps({"id": value["id"], "result": result}))
        except (ConnectionClosed, OSError, TimeoutError):
            return

    def __enter__(self):
        self.server = unix_serve(self.handle, str(self.path), close_timeout=0.1)
        self.worker = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.worker.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.worker.join(timeout=3)
        assert not self.worker.is_alive(), "ISOLATED CODEX SERVER DID NOT STOP"

    @property
    def endpoint(self):
        return "unix://" + str(self.path)


@pytest.fixture
def fake_codex():
    with tempfile.TemporaryDirectory(prefix="f2x-", dir="/tmp") as short:
        with FakeCodex(Path(short) / "codex.sock") as fake:
            yield fake


class RunningService:
    def __init__(self, machine: Machine, native: Native | None, polling: bool):
        self.service = Service(machine, native)
        self.machine = machine
        self.socket = socket.socket()
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen()
        self.url = "http://127.0.0.1:" + str(self.socket.getsockname()[1])
        app = create_app(self.service, polling=polling, advertised_url=self.url)
        config = uvicorn.Config(app, log_level="critical", lifespan="on")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(
            target=self.server.run, kwargs={"sockets": [self.socket]}, daemon=True
        )

    def __enter__(self):
        self.thread.start()
        until = time.monotonic() + 5
        while not self.server.started and self.thread.is_alive() and time.monotonic() < until:
            time.sleep(0.01)
        assert self.server.started, "ISOLATED SERVICE DID NOT START"
        assert rpc(self.url, "health")["machine_id"] == self.machine.machine_id
        return self

    def __exit__(self, *args):
        self.server.should_exit = True
        self.thread.join(timeout=5)
        self.socket.close()
        assert not self.thread.is_alive(), "ISOLATED SERVICE DID NOT DRAIN AND STOP"


@pytest.fixture
def running_service():
    return lambda machine, native=None, polling=False: RunningService(machine, native, polling)

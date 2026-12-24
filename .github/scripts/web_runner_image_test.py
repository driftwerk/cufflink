#!/usr/bin/env python3
"""Starts a built web-runner image on a real Next.js app and reads a page through it.

The app is bundled as `cufflink deploy` packs one (.next, node_modules and package.json), without the native
compiler packages (@next/swc-*) that Next.js would otherwise ask npm's registry setting to download: a bundle
built on another operating system holds none that load here. The app's next.config.ts, the file whose reading needs
that compiler, is left out of the bundle as every bundle leaves it out. The image holds neither npm nor npx, so the
page is served only when nothing on the way to it needs them.

The runner is tenant-scoped with deploy events off, so the runner API, answered here, is all it reads.
"""

import argparse
import hashlib
import http.server
import json
import pathlib
import shutil
import subprocess
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request

PNPM = "pnpm@12.30.1"
TENANT, SERVICE, SERVICE_ID = "acme", "catalog-service", "00000000-0000-4000-8000-000000000001"
KEY = "cfr_AAAAAAAAAAAA_test"
RUNNER_PORT = 3100
SERVED = f"served as {TENANT}/{SERVICE}"
WAIT_SECONDS = 90

APP = {
    "package.json": json.dumps({
        "name": SERVICE,
        "private": True,
        "scripts": {"build": "next build"},
        "dependencies": {"next": "16.5.3", "react": "19.3.1", "react-dom": "19.3.1"},
        "devDependencies": {"typescript": "5.9.3", "@types/node": "24.10.1", "@types/react": "19.2.7"},
    }),
    # time-based: indirect dependencies resolve to what was published by the time of the newest direct one, so the
    # app stays the same without a lockfile, which the scan of this repository would read as something it ships.
    "pnpm-workspace.yaml": "nodeLinker: hoisted\nresolutionMode: time-based\n",
    "next.config.ts": "export default { poweredByHeader: false };\n",
    "app/layout.js": "export default ({ children }) => <html><body>{children}</body></html>;\n",
    "app/page.js": (
        'export const dynamic = "force-dynamic";\n'
        "export default () => <p>{`served as ${process.env.CUFFLINK_TENANT}/${process.env.CUFFLINK_SERVICE}`}</p>;\n"
    ),
}


def run(*cmd, cwd=None):
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=cwd, check=True)


def bundle(work):
    app = work / "app"
    for name, contents in APP.items():
        path = app / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents)
    run("npx", "--yes", PNPM, "install", "--ignore-scripts", cwd=app)
    run("npx", "--yes", PNPM, "run", "build", cwd=app)
    compilers = list((app / "node_modules/@next").glob("swc-*"))
    assert compilers, "the build used no @next/swc package, so leaving them out proves nothing"
    for compiler in compilers:
        shutil.rmtree(compiler)
    shutil.rmtree(app / ".next/cache", ignore_errors=True)
    packed = work / "bundle.tar.gz"
    with tarfile.open(packed, "w:gz", compresslevel=1) as tar:
        for name in (".next", "node_modules", "package.json"):
            tar.add(app / name, arcname=name)
    return packed.read_bytes()


def runner_api(data):
    sha256 = hashlib.sha256(data).hexdigest()
    app = {"service_id": SERVICE_ID, "service_name": SERVICE, "version": 1, "sha256": sha256, "size": len(data)}
    answers = {
        "/api/runner/web": json.dumps({"tenant": TENANT, "apps": [app]}).encode(),
        f"/api/runner/web/{SERVICE_ID}/environment": json.dumps({"environment": {}}).encode(),
        f"/api/runner/web/{SERVICE_ID}/{sha256}": data,
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            known = self.headers.get("authorization") == f"RunnerKey {KEY}"
            body = answers.get(self.path) if known else None
            self.send_response(200 if body is not None else 404 if known else 401)
            body = body if body is not None else b"{}"
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server.server_address[1]


def absent(image, *names):
    """Fails when the image has any of the commands, and when it has no node: then the check itself is broken."""
    script = 'node --version || exit 1; for name; do ! command -v "$name" || exit 1; done'
    run("docker", "run", "--rm", "--entrypoint", "sh", image, "-c", script, "sh", *names)


def page():
    request = urllib.request.Request(
        f"http://127.0.0.1:{RUNNER_PORT}/", headers={"host": f"{SERVICE}--{TENANT}.example.com"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")
    except OSError as e:
        return None, str(e)


def served(container):
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        status, body = page()
        if status == 200 and SERVED in body:
            return
        state = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", container], capture_output=True, text=True, check=True,
        )
        if state.stdout.strip() != "true":
            raise SystemExit("the web runner exited before it served the app")
        if time.monotonic() > deadline:
            raise SystemExit(f"no page after {WAIT_SECONDS}s; the last answer was {status}: {body[:500]}")
        time.sleep(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("image")
    image = parser.parse_args().image

    absent(image, "npm", "npx")
    with tempfile.TemporaryDirectory() as work:
        port = runner_api(bundle(pathlib.Path(work)))
    settings = {
        "WEB_TENANT": TENANT,
        "PLATFORM_URL": f"http://127.0.0.1:{port}",
        "CUFFLINK_RUNNER_KEY": KEY,
        "CUFFLINK_BASE_DOMAIN": "example.com",
        "WEB_EVENTS": "off",
        "WEB_RECONCILE_SECS": "1",
    }
    env = [arg for name, value in settings.items() for arg in ("--env", f"{name}={value}")]
    container = subprocess.run(
        ["docker", "run", "--detach", "--network", "host", *env, image], capture_output=True, text=True, check=True,
    ).stdout.strip()
    try:
        served(container)
        print(f"the image served the app: {SERVED}")
    finally:
        subprocess.run(["docker", "logs", "--tail", "60", container])
        subprocess.run(["docker", "rm", "--force", container], stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()

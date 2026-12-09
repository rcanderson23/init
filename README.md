# init

## Run Codex with a PTY

With Rust, `just`, and an authenticated Codex CLI installed, start the daemon
from this repository. Make sure `codex` is on the daemon's `PATH`:

```sh
just server
```

In another terminal, start Codex as a named service and attach to its PTY:

```sh
just ctl start --pty codex -- codex
just ctl attach codex
```

Press **Ctrl+]** or **Ctrl+Z** to detach while Codex keeps running. Run the `attach` command again
to reconnect.

Check status, stop the service, and remove it when finished:

```sh
just ctl get codex
just ctl stop codex
just ctl delete codex
```


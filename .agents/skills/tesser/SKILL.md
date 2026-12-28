---
name: tesser
description: Run ghfs Linux builds, checks and tests on a Tesser workbench, including scratch FUSE end-to-end tests.
---

# ghfs on Tesser

Read `tesser --help` and the command's `--help` first. If tesser is not on PATH,
this machine currently installs it at `$HOME/.tesser/bin/tesser`.

Run from the local ghfs worktree. Source stays local and exec syncs it.
For the Blood build use a disposable workbench and follow the
[development guide](../../../blood/README.md).

```sh
tesser exec <box> -- bash blood/tools/bootstrap.sh bash -c '
  sudo systemd-run --quiet --wait --pipe --collect --expand-environment=no -p MemoryMax=1G \
    -p User="$(id -un)" -p WorkingDirectory="$PWD" \
    --setenv=PATH="$PATH" --setenv=HOME="$HOME" make check check-mount'
```

To check the Nix development environment on a disposable Ubuntu workbench,
use the wrapper. It includes uncommitted sources in the flake.

```sh
tesser exec <box> -- bash .agents/skills/tesser/run.sh make check
```

Never edit source on the box. Read logs with `tesser ssh <box> -- cat <path>`
because `tesser exec` syncs first.

Long commands run as the tool's background task, never nohup on the box.
Use unique scratch mount and cache paths with the newly built `ghfs mount`.
Keep the installed service untouched. The workbench has `/dev/fuse`. Put the
system `/usr/bin` ahead of Nix for its setuid fusermount3 if needed. Keep a
MemoryMax=1G cgroup around resource acceptance tests.

macOS NFS requires the actual Mac. `ssh mac "/bin/bash -lc '<command>'"`
restores its Nix PATH. Use an isolated scratch checkout, mount and cache.
Never touch the existing launchd service or `/tmp/ghfs` mount.

Record the workbench ID, commands, exit codes and evidence. Remove only boxes
this task created after retrieving logs/artifacts and finishing tests.

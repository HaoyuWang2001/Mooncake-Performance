"""Run path layout shared by every scenario runner.

Pure layout: no engine/scenario/deployment names.  Remote paths are always
POSIX while local paths follow the host OS; mixing them was a real bug
(Windows orchestrator inserted a backslash into a bash path).
"""
import os
import posixpath

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
CONFIGS_DIR = os.path.join(ROOT, "configs")
RESULTS_DIR = os.path.join(ROOT, "outputs")


def remote_layout(globals_cfg, ts):
    """(remote_dir, remote_scripts, remote_log_dir) for one run.

    A pod workspace (when present) isolates the whole run inside the pod;
    otherwise the ssh remote dirs come from global.json verbatim.
    """
    workspace = globals_cfg.get("_pod_workspace")
    if workspace:
        remote_dir = workspace
        remote_scripts = posixpath.join(workspace, "scripts")
        remote_log_dir = posixpath.join(workspace, "logs", ts)
    else:
        remote_dir = globals_cfg["remote_dir"]
        remote_scripts = posixpath.join(remote_dir, "scripts")
        remote_log_dir = posixpath.join(
            globals_cfg["remote_results_dir"], ts, "logs")
    return remote_dir, remote_scripts, remote_log_dir


def local_log_dir(result_dir, cfg_name):
    import os
    return os.path.join(result_dir, "logs", cfg_name)


def remote_profiling_dir(remote_log_dir, cfg_name):
    """POSIX join for the remote per-config profiling dir."""
    return posixpath.join(remote_log_dir, "profiling", cfg_name)

import subprocess
from pathlib import Path

import pytest


@pytest.fixture
def deployment(tmp_path: Path) -> Path:
    root = Path(__file__).resolve().parents[3]
    for name in ("deployment.yaml", "content-pdf/deployment.yaml", "migrate.yaml"):
        target = tmp_path / "k8s" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((root / "k8s" / name).read_bytes())
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  "kustomize k8s") cat k8s/deployment.yaml k8s/content-pdf/deployment.yaml;;\n'
        '  *" apply -f -") cat > applied; exit "$APPLY_EXIT";;\n'
        '  *" rollout status "*) printf "%s\\n" "$@" > rollout;;\n'
        "  *) exit 99;;\n"
        "esac\n"
    )
    kubectl.chmod(0o755)
    return tmp_path


def deploy(directory: Path, apply_exit: int = 0) -> int:
    makefile = Path(__file__).resolve().parents[3] / "Makefile"
    return subprocess.run(
        ["make", "-f", str(makefile), "deploy", "IMAGE=aiip-content:fresh"],
        cwd=directory,
        env={"PATH": f"{directory}:/usr/bin:/bin", "APPLY_EXIT": str(apply_exit)},
    ).returncode


@pytest.mark.case(id="CNT-DEPLOY-001")
@pytest.mark.parametrize("apply_exit", [0, 42])
def test_deploy_rolls_out_only_after_apply(deployment: Path, apply_exit: int) -> None:
    result = deploy(deployment, apply_exit)
    assert (result == 0) == (apply_exit == 0)
    applied = (deployment / "applied").read_text()
    assert applied.count("image: aiip-content:fresh\n") == 2
    rollout = deployment / "rollout"
    if apply_exit:
        assert not rollout.exists()
    else:
        args = rollout.read_text().splitlines()
        targets = [arg for arg in args if arg.startswith("deployment/")]
        assert sorted(targets) == ["deployment/content", "deployment/content-pdf"]


@pytest.mark.case(id="CNT-DEPLOY-002")
@pytest.mark.parametrize("target", ["api", "pdf", "both"])
@pytest.mark.parametrize("replacement", ["", "image: aiip-content:previous"])
def test_deploy_rejects_invalid_image(deployment: Path, target: str, replacement: str) -> None:
    for role, folder in (("api", "k8s"), ("pdf", "k8s/content-pdf")):
        if target in (role, "both"):
            path = deployment / folder / "deployment.yaml"
            image = "image: aiip-content:dev"
            manifest = path.read_text()
            assert image in manifest
            path.write_text(manifest.replace(image, replacement) + f"\n# {image}\n")
    assert deploy(deployment) != 0
    assert not (deployment / "applied").exists()
    assert not (deployment / "rollout").exists()

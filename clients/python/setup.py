"""Builds meshd-client (docs/adr/0047).

The stubs of mesh.proto are generated here, when the package is built, and are
never checked in. The contract is the repository's one file,
api/api-grpc/proto/mesh/v1/mesh.proto; an sdist carries a copy of it under proto/.
"""

import re
import shutil
from importlib import metadata
from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist

HERE = Path(__file__).parent.resolve()
CONTRACT = Path("mesh/v1/mesh.proto")
IN_THE_REPOSITORY = HERE.parent.parent / "api" / "api-grpc" / "proto"
IN_AN_SDIST = HERE / "proto"
GENERATOR = "grpcio-tools"
NEEDED_BY_THE_STUBS = ("grpcio", "protobuf")


def proto_root():
    for root in (IN_THE_REPOSITORY, IN_AN_SDIST):
        if (root / CONTRACT).is_file():
            return root
    raise SystemExit(f"{CONTRACT} is neither in {IN_THE_REPOSITORY} nor in {IN_AN_SDIST}")


def requirements_of_the_stubs():
    """What the generator that writes the stubs asks of the code that loads them.

    Generated stubs refuse a grpcio or a protobuf older than their generator's, so
    the package requires what the grpcio-tools it was built with requires.
    """
    needed = []
    for requirement in metadata.requires(GENERATOR) or []:
        name = re.match(r"[A-Za-z0-9._-]+", requirement).group(0).lower()
        if name in NEEDED_BY_THE_STUBS and ";" not in requirement:
            needed.append(requirement)
    if len(needed) != len(NEEDED_BY_THE_STUBS):
        raise SystemExit(f"{GENERATOR} does not say which {NEEDED_BY_THE_STUBS} it needs: {needed}")
    return needed


class BuildWithStubs(build_py):
    def run(self):
        super().run()
        from grpc_tools import protoc

        root = proto_root()
        out = Path(self.build_lib)
        out.mkdir(parents=True, exist_ok=True)
        failed = protoc.main([
            "protoc",
            f"-I{root}",
            f"--python_out={out}",
            f"--pyi_out={out}",
            f"--grpc_python_out={out}",
            str(CONTRACT),
        ])
        if failed:
            raise SystemExit(f"protoc could not generate the stubs of {root / CONTRACT}")
        shutil.copyfile(root / CONTRACT, out / CONTRACT)


class SdistWithContract(sdist):
    def make_release_tree(self, base_dir, files):
        super().make_release_tree(base_dir, files)
        carried = Path(base_dir) / "proto" / CONTRACT
        carried.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(proto_root() / CONTRACT, carried)


setup(
    install_requires=requirements_of_the_stubs(),
    cmdclass={"build_py": BuildWithStubs, "sdist": SdistWithContract},
)

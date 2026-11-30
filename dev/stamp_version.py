"""Writes the version number (from the VERSION file in the project root) and
the current time into version.py. Run by build.bat / build_win7.bat right
before PyInstaller runs, so the .exe carries the version and the actual build
time - not, say, whenever the code was last committed.

To release a new version: change the number in VERSION, then run both builds."""
import os
from datetime import datetime


def main():
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(project_root, "VERSION")) as f:
        version = f.read().strip()
    ts = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %z")
    with open(os.path.join(project_root, "version.py"), "w") as f:
        f.write(f'VERSION = "{version}"\n')
        f.write(f'BUILD_TIMESTAMP = "{ts}"\n')
    print(f"Stamped version.py: {version} ({ts})")


if __name__ == "__main__":
    main()

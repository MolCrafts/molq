# Releasing

0.9.0 replaces the 0.8 API without compatibility or automatic jobs.db migration. It does not delete user data or native tasks.

1. Update the version in pyproject.toml, and in sdk/typescript with `npm version --no-git-tag-version VERSION`. Regenerate the contract and client types: the binary, the service and molq.__version__ read the version from the contract. tests/v09/test_packaging.py fails if one of them differs.
2. Run the gates of AGENTS.md: pre-commit on all files and every task of tools/ci.sh.
3. Run tools/build_wheels.py --sdist. From the unpacked sdist it cross-builds one py3-none wheel per platform (Linux glibc/musl, macOS 12+, Windows; x86_64 and arm64) and checks each wheel's tag and binary header. Install a wheel into a clean environment and run tools/check_wheel.py outside the checkout. Check package metadata and npm pack contents. The release workflow publishes the artifacts its build job produced with the same script.
4. Confirm Linux/macOS and Windows control-plane CI. Document native Scheduler mapping limits and actual live-cluster evidence.
5. Tag only after validation. The existing v* release workflow requires reusable CI and matching package version before PyPI trusted publishing. A master push alone does not publish a package.

TypeScript publishing is a separate explicit registry release; building/testing the package does not publish it.

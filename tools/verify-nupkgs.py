#!/usr/bin/env python3
"""Verify packed NuGet (.nupkg/.snupkg) archives against release.yml and package metadata invariants."""

import argparse
import re
import sys
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

EXPECTED_AUTHORS = ".NET Foundation and Contributors"
EXPECTED_PROJECT_URL = "https://koralium.github.io/flowtide/"
EXPECTED_REPO_URL = "https://github.com/koralium/flowtide"
EXPECTED_ICON = "flowtidelogo_256x256.png"
EXPECTED_README = "README.md"
EXPECTED_NOTICE = "NOTICE.md"
GENERIC_FALLBACK_DESC = "Flowtide.NET streaming SQL query and real-time data integration engine."
DUAL_LICENSE_PACKAGES = {
    "FlowtideDotNet.MiMalloc",
    "FlowtideDotNet.Core",
    "FlowtideDotNet.Base",
    "FlowtideDotNet.Substrait",
}
NET8_ONLY_PACKAGES = {"FlowtideDotNet.Cluster.Orleans"}

FORBIDDEN_DEPENDENCIES = {
    "Microsoft.Extensions.Logging.Console",
    "Microsoft.Extensions.Logging.Debug",
    "Microsoft.Orleans.Sdk",
    "System.Linq.Async",
    "Fody",
    "InlineIL.Fody",
    "Grpc.Tools",
    "Roslyn.Diagnostics.Analyzers",
}


def parse_release_project_paths(workflow_path: Path) -> list[str]:
    text = workflow_path.read_text(encoding="utf-8")
    matches = re.findall(r"(?m)^\s*dotnet\s+pack\b[^\r\n]*?\b(src/[^\s\"']+\.csproj)", text)
    if not matches:
        raise RuntimeError(f"No dotnet pack project entries found in {workflow_path}")
    return matches


def parse_release_packages(workflow_path: Path) -> list[str]:
    return [Path(m).stem for m in parse_release_project_paths(workflow_path)]


def local_tag(elem: ET.Element) -> str:
    return elem.tag.split("}", 1)[-1]


def find_child(parent: ET.Element, name: str) -> ET.Element | None:
    for child in parent:
        if local_tag(child) == name:
            return child
    return None


def normalize_repo_url(url: str) -> str:
    normalized = url.strip().rstrip("/")
    if normalized.endswith(".git"):
        normalized = normalized[:-4]
    return normalized


def verify_package(nupkg_path: Path, expected_id: str, expected_version: str) -> list[str]:
    errors: list[str] = []
    snupkg_path = nupkg_path.with_suffix(".snupkg")
    snupkg_entries: set[str] | None = None
    if not snupkg_path.is_file():
        errors.append(f"{expected_id}: missing matching symbol package {snupkg_path.name}")
    else:
        try:
            with zipfile.ZipFile(snupkg_path, "r") as szf:
                snupkg_entries = set(szf.namelist())
        except zipfile.BadZipFile:
            errors.append(f"{expected_id}: corrupt symbol package {snupkg_path.name}")

    with zipfile.ZipFile(nupkg_path, "r") as zf:
        entries = set(zf.namelist())

        for required in (EXPECTED_README, EXPECTED_ICON, EXPECTED_NOTICE):
            if required not in entries:
                errors.append(f"{expected_id}: missing required root file '{required}'")

        if expected_id == "FlowtideDotNet.AspNetCore":
            leaked = [e for e in entries if "node_modules/" in e or e.startswith("ClientApp/")]
            if leaked:
                errors.append(f"{expected_id}: leaked SPA files in archive: {leaked[:3]}")

        dll_entries = [e for e in entries if e.startswith("lib/") and e.endswith(".dll")]
        if not dll_entries:
            errors.append(f"{expected_id}: no lib/*/*.dll entries found")
        tfms = set()
        for dll in dll_entries:
            parts = dll.split("/")
            if len(parts) >= 3:
                tfms.add(parts[1])
            xml_entry = dll[:-4] + ".xml"
            if xml_entry not in entries:
                errors.append(f"{expected_id}: missing XML documentation file '{xml_entry}'")
            if snupkg_entries is not None:
                pdb_entry = dll[:-4] + ".pdb"
                if pdb_entry not in snupkg_entries:
                    errors.append(f"{expected_id}: missing symbol file '{pdb_entry}' in {snupkg_path.name}")
            if expected_id == "FlowtideDotNet.AspNetCore":
                dll_bytes = zf.read(dll)
                if b"ClientApp.out.index.html" not in dll_bytes:
                    errors.append(f"{expected_id}: embedded UI resource 'ClientApp.out.index.html' missing from '{dll}'")

        expected_tfms = {"net8.0"} if expected_id in NET8_ONLY_PACKAGES else {"net8.0", "net10.0"}
        if tfms != expected_tfms:
            errors.append(f"{expected_id}: expected TFMs {sorted(expected_tfms)}, found {sorted(tfms)}")

        nuspecs = [e for e in entries if e.endswith(".nuspec")]
        if len(nuspecs) != 1:
            errors.append(f"{expected_id}: expected 1 .nuspec, found {len(nuspecs)}")
            return errors

        root = ET.fromstring(zf.read(nuspecs[0]))
        meta = find_child(root, "metadata")
        if meta is None:
            errors.append(f"{expected_id}: missing <metadata> in .nuspec")
            return errors

        def text_of(tag: str) -> str:
            el = find_child(meta, tag)
            return (el.text or "").strip() if el is not None else ""

        if text_of("id") != expected_id:
            errors.append(f"{expected_id}: nuspec id mismatch '{text_of('id')}'")
        if text_of("version") != expected_version:
            errors.append(f"{expected_id}: nuspec version '{text_of('version')}' != '{expected_version}'")
        if text_of("authors") != EXPECTED_AUTHORS:
            errors.append(f"{expected_id}: unexpected authors '{text_of('authors')}'")
        if text_of("projectUrl") != EXPECTED_PROJECT_URL:
            errors.append(f"{expected_id}: unexpected projectUrl '{text_of('projectUrl')}'")
        if text_of("icon") != EXPECTED_ICON:
            errors.append(f"{expected_id}: unexpected icon '{text_of('icon')}'")
        if text_of("readme") != EXPECTED_README:
            errors.append(f"{expected_id}: unexpected readme '{text_of('readme')}'")

        lic = find_child(meta, "license")
        expected_lic = "Apache-2.0 AND MIT" if expected_id in DUAL_LICENSE_PACKAGES else "Apache-2.0"
        if lic is None or lic.attrib.get("type") != "expression" or (lic.text or "").strip() != expected_lic:
            actual_lic = f"{lic.attrib.get('type')}:{(lic.text or '').strip()}" if lic is not None else "(missing)"
            errors.append(f"{expected_id}: expected license expression '{expected_lic}', got '{actual_lic}'")

        repo = find_child(meta, "repository")
        repo_url = normalize_repo_url(repo.attrib.get("url", "")) if repo is not None else ""
        if repo is None or repo.attrib.get("type") != "git" or repo_url != EXPECTED_REPO_URL:
            errors.append(f"{expected_id}: invalid <repository> element (url='{repo_url}')")
        elif not repo.attrib.get("commit"):
            errors.append(f"{expected_id}: missing commit attribute on <repository>")

        desc = text_of("description")
        if not desc or desc in ("Package Description", GENERIC_FALLBACK_DESC):
            errors.append(f"{expected_id}: placeholder or generic fallback description '{desc}'")
        if expected_id == "FlowtideDotNet.Lineage.DataHub" and "openlineage" in desc.lower():
            errors.append(f"{expected_id}: inaccurate OpenLineage claim in description '{desc}'")

        def check_dep(dep: ET.Element, tfm_label: str) -> None:
            dep_id = dep.attrib.get("id", "")
            dep_ver = dep.attrib.get("version", "")
            if dep_id in FORBIDDEN_DEPENDENCIES:
                errors.append(f"{expected_id} [{tfm_label}]: forbidden dependency '{dep_id}' ({dep_ver})")
            if dep_id.startswith("FlowtideDotNet.") and dep_ver != expected_version:
                errors.append(
                    f"{expected_id} [{tfm_label}]: internal dependency '{dep_id}' has version '{dep_ver}', expected '{expected_version}'"
                )

        deps = find_child(meta, "dependencies")
        if deps is not None:
            for child in deps:
                tag = local_tag(child)
                if tag == "group":
                    tfm = child.attrib.get("targetFramework", "")
                    for dep in child:
                        if local_tag(dep) == "dependency":
                            check_dep(dep, tfm)
                elif tag == "dependency":
                    check_dep(child, "ungrouped")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nupkg_dir", nargs="?", type=Path, help="Directory containing packed .nupkg and .snupkg files")
    parser.add_argument("version", nargs="?", help="Expected NuGet package version (e.g. 0.16.0)")
    parser.add_argument(
        "--workflow",
        type=Path,
        default=Path(".github/workflows/release.yml"),
        help="Path to release workflow YAML listing packed projects",
    )
    parser.add_argument(
        "--list-projects",
        action="store_true",
        help="Print the relative .csproj paths listed for dotnet pack in the release workflow and exit",
    )
    args = parser.parse_args()

    if args.list_projects:
        for proj in parse_release_project_paths(args.workflow):
            print(proj)
        return 0

    if args.nupkg_dir is None or not args.version:
        parser.error("nupkg_dir and version are required unless --list-projects is passed")

    expected_packages = parse_release_packages(args.workflow)
    expected_filenames = {f"{pkg}.{args.version}.nupkg": pkg for pkg in expected_packages}
    actual_nupkgs = {p.name: p for p in sorted(args.nupkg_dir.glob("*.nupkg"))}

    errors: list[str] = []
    missing = sorted(set(expected_filenames) - set(actual_nupkgs))
    extra = sorted(set(actual_nupkgs) - set(expected_filenames))
    if missing:
        errors.append(f"Missing expected .nupkg files: {missing}")
    if extra:
        errors.append(f"Unexpected extra .nupkg files: {extra}")

    for filename, pkg_id in sorted(expected_filenames.items()):
        if filename in actual_nupkgs:
            errors.extend(verify_package(actual_nupkgs[filename], pkg_id, args.version))

    if errors:
        print(f"FAILED: {len(errors)} NuGet package verification error(s):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"OK: Verified {len(expected_packages)} .nupkg and .snupkg archives for version {args.version} "
        f"(metadata, README, icon, NOTICE, XML docs, PDBs, AspNetCore UI, TFMs, and clean dependency groups)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

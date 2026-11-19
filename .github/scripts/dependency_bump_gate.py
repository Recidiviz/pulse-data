"""Decides whether HelperBot may approve a dependency bump PR.

.github/workflows/dependency-bump-automerge.yml runs this script for PRs from
three authors:

- dependabot[bot]: patch or minor updates, as dependabot/fetch-metadata
  reports them.
- aikido-autofix[bot]: Aikido AutoFix PRs that fix one package with a patch or
  minor upgrade, as the title states.
- claude[bot]: PRs labeled "Type: Dependency Upgrade", such as the ones the
  Claude dependency triage workflow opens.

For every author, every event must come from the author's bot, and every
commit must be verified. Dependabot and Aikido commits must also be authored
by the bot. A Claude commit author proves nothing (see COMMIT_AUTHORS), so for
Claude PRs the event actor is the only identity check. The diff must change
only dependency manifests, lockfiles and Dockerfile FROM lines:

- Each changed manifest line is a version line for an allowed package. Each
  package loses exactly one line and gains exactly one line, and its new
  version is higher with the same major version. A Docker tag, and a 0.x
  version in a Claude PR, also keeps its minor version.
- Each lockfile line the PR adds comes from an allowed registry over https,
  with no git, file or other non-registry source, no install script and no
  change to the Yarn lockfile metadata.
- The PR changes at most MAX_CHANGED_LINES lines.

dependency_bump_gate_cases.json holds the expected decision for a set of PRs.
The same file is in recidiviz-dashboards and security-operations-automation,
whose JavaScript gates must give the same decisions, so keep it byte for byte
identical in all three repos.

The script reads the PR and its diff through the GitHub API with gh, and
never checks out or runs PR code. It writes approved=true and a summary to
GITHUB_OUTPUT only when every check passes. A failed check prints its reason,
such as "[lockfile_source] uv.lock adds ...", and exits 0 with no approval; an
error it does not expect exits non-zero, which also means no approval.

Environment:
    REPO: the owner/name of the repository.
    PR_NUMBER: the number of the PR.
    HEAD_SHA: the head commit of the PR when the workflow run started.
    GITHUB_OUTPUT: the step output file.
    GH_TOKEN: a token that can read the PR.
    EVENT_ACTION: the pull_request event action, such as "synchronize".
    EVENT_ACTOR: the account that caused the event. On a push, the pusher.
    DEPENDABOT_DEPENDENCIES_JSON: the updated-dependencies-json output of
        dependabot/fetch-metadata. Only read for Dependabot PRs.
"""
import json
import os
import re
import subprocess
import sys
from typing import Any, Callable, Dict, List, Optional, Tuple

DEPENDABOT = "dependabot[bot]"
AIKIDO = "aikido-autofix[bot]"
CLAUDE = "claude[bot]"
DEPENDENCY_LABEL = "Type: Dependency Upgrade"

# The account each bot's commits must be authored by, or None when the commit
# author proves nothing. GitHub links the commit author that
# claude-code-action uses to the login "claude", an unrelated person's
# account, and anyone can set that author. So for Claude PRs only the event
# actor, claude[bot], counts.
COMMIT_AUTHORS: Dict[str, Optional[str]] = {
    DEPENDABOT: DEPENDABOT,
    AIKIDO: AIKIDO,
    CLAUDE: None,
}

# Larger diffs are not routine bumps and are too big to check line by line.
MAX_CHANGED_LINES = 400

# The hosts that the lockfiles in Recidiviz repos resolve packages from.
ALLOWED_HOSTS = {
    "files.pythonhosted.org",
    "pypi.org",
    "registry.npmjs.org",
    "registry.yarnpkg.com",
}

DEPENDABOT_ECOSYSTEMS = {"npm_and_yarn", "uv", "pip", "docker"}
PATCH_OR_MINOR = {"version-update:semver-patch", "version-update:semver-minor"}

PYTHON_MANIFEST = re.compile(r"^(pyproject\.toml|requirements[\w.-]*\.txt)$")
NPM_MANIFEST = re.compile(r"^package\.json$")
DOCKERFILE = re.compile(r"^(Dockerfile(\.[\w.-]+)?|[^/]+\.Dockerfile)$")
LOCKFILE = re.compile(r"^(uv\.lock|package-lock\.json|yarn\.lock|pnpm-lock\.yaml)$")

# Aikido titles a single-package fix like "[Aikido] Fix security issue in qs
# via minor version upgrade from 6.16.0 to 6.16.1 in frontends". Grouped fixes
# read "Fix 11 security issues in litellm, scipy, ..." and do not match.
AIKIDO_TITLE = re.compile(
    r"^\[Aikido\] Fix (?:security issue|\d+ security issues) in (?P<pkg>[^\s,]+)"
    r" via (?P<kind>patch|minor) version upgrade"
    r" from v?(?P<from_major>\d+)\.\S* to v?(?P<to_major>\d+)\.\S*(?: in \S+)?$"
)

# One PEP 508 requirement with version specifiers only, such as
# "litellm==1.83.10", from a pyproject.toml list or a requirements file. A URL,
# a path or a git reference does not match.
_SPECIFIER = r"(?:===|~=|==|!=|<=|>=|<|>)\s*[A-Za-z0-9.*+!_-]+"
PYTHON_VERSION_LINE = re.compile(
    r'^"?(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[A-Za-z0-9,._ -]+\])?\s*'
    rf"(?P<version>{_SPECIFIER}(?:\s*,\s*{_SPECIFIER})*)"
    r"\s*(?:;[A-Za-z0-9_.'<>=!~ ()]*)?\"?,?\s*(?:#.*)?$"
)

# One package.json dependency with a plain version range, such as
# "qs": "^6.16.1". A URL, git, file: or npm: alias does not match.
NPM_VERSION_LINE = re.compile(
    r'^"(?P<name>(?:@[a-z0-9][a-z0-9._~-]*/)?[a-z0-9][a-z0-9._~-]*)"\s*:\s*'
    r'"(?P<version>[\^~]?(?:[<>]=?|=)?v?\d+(?:\.\d+){0,2}(?:-[0-9A-Za-z.-]+)?)"\s*,?$'
)

# A Dockerfile FROM line with a tag or a digest, such as
# "FROM python:3.11-slim AS builder". An image from a registry with a port
# does not match.
FROM_LINE = re.compile(
    r"^FROM\s+(?P<platform>--platform=\S+\s+)?(?P<name>[a-z0-9][a-z0-9._/-]*)"
    r"(?::(?P<tag>[\w.-]+))?(?:@(?P<digest>sha256:[0-9a-f]{64}))?"
    r"(?P<stage>\s+AS\s+[\w.-]+)?$",
    re.IGNORECASE,
)

# The first version in a spec such as "^1.7.2", ">=2.32.0,<3" or "3.12-slim",
# and the text after it.
VERSION = re.compile(r"(\d+)(?:\.(\d+))?(?:\.(\d+))?(.*)$")

URL = re.compile(r"\b([a-z][a-z0-9+.-]*)://([^/\s\"'#?:]+)", re.IGNORECASE)
NON_REGISTRY_SOURCE = re.compile(
    r"(?:^|[\s\"'(=@,{\[])(?:git\+[a-z]+:|git:|github:|gitlab:|bitbucket:|gist:"
    r"|file:|link:|portal:|exec:|workspace:|patch:)",
    re.IGNORECASE,
)
SOURCE_KEY = re.compile(r"(?:^|[\s\"{,])(?:resolved|tarball|url)(?:\"?\s*[:=]|\s+\")")
INSTALL_SCRIPT = re.compile(r'"hasInstallScript"\s*:\s*true|\brequiresBuild:\s*true\b')
YARN_METADATA = re.compile(r"^(?:__metadata:|cacheKey:)")
UV_SOURCE = re.compile(r"\bsource\s*=")
UV_PYPI_SOURCE = 'source = { registry = "https://pypi.org/simple" }'
PNPM_NON_REGISTRY = re.compile(r"\btype:\s*(?:directory|git)\b")


class Rejected(Exception):
    """A check failed, so HelperBot does not approve the PR.

    Args:
        code: the reason code that dependency_bump_gate_cases.json uses, such
            as "lockfile_source".
        message: what failed, for the workflow log.
    """

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code


class Policy:
    """What the PR author may change.

    Args:
        packages: the package names a manifest line may change, or None for
            any package.
        claude: whether the PR comes from Claude. A Claude PR must change at
            least one manifest version, and a 0.x version in it must keep its
            minor version, since a 0.x minor bump can break callers.
        summary: a short description of the PR for the approval message.
    """

    def __init__(
        self, packages: Optional[List[str]], claude: bool, summary: str
    ) -> None:
        self.packages = packages
        self.claude = claude
        self.summary = summary


class Event:
    """The pull_request event that started the workflow run.

    Args:
        repo: the owner/name of the repository.
        head_sha: the head commit of the PR when the run started.
        action: the event action, such as "synchronize", or "" if unknown.
        actor: the account that caused the event. On a push, the pusher.
        dependencies_json: the updated-dependencies-json output of
            dependabot/fetch-metadata, or "" for other authors.
    """

    def __init__(
        self,
        repo: str,
        head_sha: str,
        action: str,
        actor: str,
        dependencies_json: str,
    ) -> None:
        self.repo = repo
        self.head_sha = head_sha
        self.action = action
        self.actor = actor
        self.dependencies_json = dependencies_json


def gh_api(path: str) -> Any:
    """Returns the parsed JSON response for one GitHub API path."""
    out = subprocess.run(
        ["gh", "api", path], check=True, capture_output=True, text=True
    ).stdout
    return json.loads(out)


def gh_api_list(path: str) -> List[Dict[str, Any]]:
    """Returns every item of a paginated GitHub API list."""
    out = subprocess.run(
        ["gh", "api", "--paginate", path, "--jq", ".[] | tojson"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [json.loads(line) for line in out.splitlines() if line]


def python_name(name: str) -> str:
    """Returns a Python package name in PEP 503 form, so Werkzeug matches
    werkzeug and typing_extensions matches typing-extensions."""
    return re.sub(r"[-_.]+", "-", name).lower()


def exact_name(name: str) -> str:
    return name


def strip_extras(name: str) -> str:
    return re.sub(r"\[[^\]]*\]$", "", name)


def changed_lines(patch: str) -> List[Tuple[str, str]]:
    """Returns (sign, text) for each non-blank added or removed line."""
    lines = []
    for line in patch.split("\n"):
        if line[:1] in ("+", "-") and line[1:].strip():
            lines.append((line[0], line[1:].strip()))
    return lines


def is_same_major_upgrade(
    old: str, new: str, keep_minor: bool, keep_suffix: bool
) -> bool:
    """Returns whether new is a higher version than old with the same major.

    A change of only an image digest ("3.12-slim@sha256:a" to
    "3.12-slim@sha256:b") also counts. keep_minor means the minor version must
    not change either, and keep_suffix that the text after the version
    ("-slim") must not change.
    """

    def strip_digest(spec: str) -> str:
        return re.sub(r"@sha256:[0-9a-f]+$", "", spec)

    if strip_digest(old) == strip_digest(new):
        return old != new
    old_match = VERSION.search(strip_digest(old))
    new_match = VERSION.search(strip_digest(new))
    if not old_match or not new_match:
        return False
    old_version = [int(old_match.group(i) or 0) for i in (1, 2, 3)]
    new_version = [int(new_match.group(i) or 0) for i in (1, 2, 3)]
    if old_version[0] != new_version[0]:
        return False
    if keep_suffix and old_match.group(4) != new_match.group(4):
        return False
    if keep_minor and old_version[1] != new_version[1]:
        return False
    return new_version > old_version


def parse_version_line(name: str, text: str) -> Optional[Tuple[str, str, str, str]]:
    """Returns (package, version, platform, stage) for a manifest line that
    sets one package's version, or None for any other line. platform and stage
    come from a Dockerfile FROM line, and are "" for other manifests.

    A Dockerfile can use one image in several stages, such as
    "FROM python:3.11-slim AS builder" and "FROM python:3.11-slim AS final",
    so the stage tells those lines apart."""
    if NPM_MANIFEST.match(name):
        match = NPM_VERSION_LINE.match(text)
        return (match["name"], match["version"], "", "") if match else None
    if PYTHON_MANIFEST.match(name):
        match = PYTHON_VERSION_LINE.match(text)
        return (match["name"], match["version"], "", "") if match else None
    match = FROM_LINE.match(text)
    if not match or not (match["tag"] or match["digest"]):
        return None
    version = (match["tag"] or "") + (f"@{match['digest']}" if match["digest"] else "")
    stage = match["stage"].split()[-1] if match["stage"] else ""
    return match["name"], version, (match["platform"] or "").strip(), stage


def check_manifest(path: str, patch: str, policy: Policy) -> int:
    """Checks that a manifest diff only raises versions of allowed packages.

    A version bump rewrites one line in place, so each package (in a
    Dockerfile, each image and stage) must lose exactly one line and gain
    exactly one line in each file. An extra line is a new dependency, override
    or setting, even for an allowed package.

    Returns the number of packages whose version changes.
    """
    name = path.split("/")[-1]
    is_docker = bool(DOCKERFILE.match(name))
    key: Callable[[str], str] = (
        python_name if PYTHON_MANIFEST.match(name) else exact_name
    )
    allowed = None if policy.packages is None else {key(p) for p in policy.packages}

    changes: Dict[str, Dict[str, List[Tuple[str, str]]]] = {}
    for sign, text in changed_lines(patch):
        parsed = parse_version_line(name, text)
        if not parsed:
            raise Rejected(
                "manifest_line",
                f"{path} changes a line that is not a package version: {sign}{text[:120]}",
            )
        package, version, platform, stage = parsed
        if allowed is not None and key(package) not in allowed:
            raise Rejected(
                "package_not_named",
                f"{path} changes {package}, which this PR does not name",
            )
        # A renamed stage reads as one image removed and another added.
        pair = f"{key(package)} AS {stage}" if stage else key(package)
        entry = changes.setdefault(pair, {"+": [], "-": []})
        entry[sign].append((version, platform))

    for package, change in changes.items():
        if len(change["-"]) != 1 or len(change["+"]) != 1:
            raise Rejected(
                "dependency_added_or_removed",
                f"{path} adds or removes {package} instead of changing its version",
            )
        (old, old_platform), (new, new_platform) = change["-"][0], change["+"][0]
        old_match = VERSION.search(old)
        zero_minor = (
            policy.claude and old_match is not None and old_match.group(1) == "0"
        )
        if old_platform != new_platform or not is_same_major_upgrade(
            old, new, keep_minor=is_docker or zero_minor, keep_suffix=is_docker
        ):
            raise Rejected(
                "not_upgrade",
                f"{path} changes {package} from {old} to {new}, which is not an allowed upgrade",
            )
    return len(changes)


def check_lockfile_line(path: str, text: str) -> None:
    """Checks that a line added to a lockfile cannot install code from outside
    the registry or run an install script.

    Resolved URLs, hashes and integrity values change in every real bump, so
    they are allowed as long as each URL is on an allowed host.
    """
    name = path.split("/")[-1]
    if INSTALL_SCRIPT.search(text):
        raise Rejected(
            "install_script", f"{path} adds a package with an install script: +{text}"
        )
    if NON_REGISTRY_SOURCE.search(text):
        raise Rejected("lockfile_source", f"{path} adds a non-registry source: +{text}")
    saw_registry_url = False
    for scheme, host in URL.findall(text):
        if scheme.lower() != "https" or host.lower() not in ALLOWED_HOSTS:
            raise Rejected(
                "lockfile_source",
                f"{path} adds a URL on {scheme}://{host}, which is not an allowed registry",
            )
        saw_registry_url = True
    if SOURCE_KEY.search(text) and not saw_registry_url:
        raise Rejected(
            "lockfile_source", f"{path} adds a source with no registry URL: +{text}"
        )
    if name == "yarn.lock" and YARN_METADATA.match(text):
        raise Rejected(
            "lockfile_metadata", f"{path} changes the Yarn lockfile metadata"
        )
    if name == "uv.lock" and UV_SOURCE.search(text) and UV_PYPI_SOURCE not in text:
        raise Rejected(
            "lockfile_source", f"{path} adds a uv source that is not PyPI: +{text}"
        )
    if name == "pnpm-lock.yaml" and PNPM_NON_REGISTRY.search(text):
        raise Rejected(
            "lockfile_source", f"{path} adds a pnpm source that is not the registry"
        )


def file_kind(path: str) -> Optional[str]:
    """Returns "manifest", "lockfile" or None. Nothing under .github/
    qualifies, because a change there can change CI, including this script."""
    if path.startswith(".github/"):
        return None
    name = path.split("/")[-1]
    if (
        PYTHON_MANIFEST.match(name)
        or NPM_MANIFEST.match(name)
        or DOCKERFILE.match(name)
    ):
        return "manifest"
    if LOCKFILE.match(name):
        return "lockfile"
    return None


def check_files(files: List[Dict[str, Any]], policy: Policy) -> None:
    """Checks that the changed files are a routine version bump."""
    if not files:
        raise Rejected("no_files", "the PR changes no files")
    total = 0
    for changed_file in files:
        path = changed_file["filename"]
        if not file_kind(path):
            raise Rejected(
                "file_type", f"{path} is not a dependency manifest or lockfile"
            )
        if changed_file["status"] != "modified":
            raise Rejected(
                "file_status", f"{path} was {changed_file['status']}, not modified"
            )
        # GitHub leaves out the patch when a file's diff is too large to show.
        if not isinstance(changed_file.get("patch"), str):
            raise Rejected("no_patch", f"GitHub sent no diff for {path}")
        total += changed_file["additions"] + changed_file["deletions"]
    if total > MAX_CHANGED_LINES:
        raise Rejected(
            "too_large", f"the PR changes {total} lines, more than {MAX_CHANGED_LINES}"
        )

    bumps = 0
    for changed_file in files:
        path, patch = changed_file["filename"], changed_file["patch"]
        if file_kind(path) == "manifest":
            bumps += check_manifest(path, patch, policy)
            continue
        for sign, text in changed_lines(patch):
            if sign == "+":
                check_lockfile_line(path, text)
    # The Claude bot names no package up front, so it must at least change one.
    if policy.claude and bumps == 0:
        raise Rejected("no_version_change", "no manifest changes a package version")


def check_identity(author: str, event: Event, commits: List[Dict[str, Any]]) -> None:
    """Checks that the event and every commit come from the author's bot."""
    if not event.actor:
        raise Rejected("actor", "the event has no actor")
    # Every event must come from the bot itself. A commit made through the
    # GitHub API can name any author and still show as verified, so a person
    # could push one, then reopen the PR or mark it ready, and get an approval
    # if only pushes were checked.
    if event.actor != author:
        raise Rejected(
            "actor", f"the {event.action} event came from {event.actor}, not {author}"
        )
    expected_commit_author = COMMIT_AUTHORS[author]
    if not commits:
        raise Rejected("commit", "the PR has no commits")
    for commit in commits:
        sha = commit["sha"][:8]
        if not commit["commit"].get("verification", {}).get("verified"):
            raise Rejected("commit", f"commit {sha} is not signed")
        commit_author = (commit.get("author") or {}).get("login")
        if (
            expected_commit_author is not None
            and commit_author != expected_commit_author
        ):
            raise Rejected(
                "commit", f"commit {sha} is authored by {commit_author}, not {author}"
            )


def aikido_policy(title: str) -> Policy:
    match = AIKIDO_TITLE.match(title)
    if not match:
        raise Rejected(
            "title", "the title is not a single-package patch or minor upgrade"
        )
    pkg = match["pkg"]
    if match["from_major"] != match["to_major"]:
        raise Rejected(
            "not_upgrade",
            f"{pkg} changes major version ({match['from_major']} to {match['to_major']})",
        )
    return Policy([pkg], False, f"a {match['kind']} upgrade of {pkg}")


def dependabot_policy(dependencies_json: str) -> Policy:
    """Builds the policy from the dependencies Dependabot lists for the PR.

    Docker digest updates carry no update type, so a Docker entry may have
    none; check_manifest then decides from the FROM lines.
    """
    try:
        dependencies = json.loads(dependencies_json or "null")
    except json.JSONDecodeError:
        dependencies = None
    if not isinstance(dependencies, list) or not dependencies:
        raise Rejected("metadata", "there is no Dependabot dependency list")
    for dependency in dependencies:
        name = dependency.get("dependencyName")
        ecosystem = dependency.get("packageEcosystem")
        update_type = dependency.get("updateType") or None
        if ecosystem not in DEPENDABOT_ECOSYSTEMS:
            raise Rejected("ecosystem", f"{name} is in the {ecosystem} ecosystem")
        if update_type not in PATCH_OR_MINOR and not (
            update_type is None and ecosystem == "docker"
        ):
            raise Rejected(
                "update_type",
                f"{name} is not a patch or minor update ({update_type or 'no update type'})",
            )
    names = [strip_extras(d["dependencyName"]) for d in dependencies]
    return Policy(
        names, False, f"a patch or minor update of {', '.join(sorted(names))}"
    )


def claude_policy(labels: List[str]) -> Policy:
    if DEPENDENCY_LABEL not in labels:
        raise Rejected("label", f'the PR does not have the "{DEPENDENCY_LABEL}" label')
    return Policy(None, True, "a set of patch or minor dependency updates")


def evaluate(
    event: Event,
    pr: Dict[str, Any],
    commits: List[Dict[str, Any]],
    files: List[Dict[str, Any]],
) -> Policy:
    """Runs every check and returns the PR's policy if all of them pass.

    pr, commits and files have the shapes the GitHub REST API returns for a
    pull request, its commits and its files.
    """
    author = pr["user"]["login"]
    if author not in COMMIT_AUTHORS:
        raise Rejected("author", f"{author} is not a dependency bot this gate knows")
    if pr["state"] != "open":
        raise Rejected("state", f"the PR is {pr['state']}")
    if pr["draft"]:
        raise Rejected("draft", "the PR is a draft")
    # A newer push has its own run, which checks that commit.
    if not pr["head"]["sha"] or pr["head"]["sha"] != event.head_sha:
        raise Rejected(
            "head_changed", "the PR head is not the commit this event is for"
        )
    if (pr["head"]["repo"] or {}).get("full_name") != event.repo:
        raise Rejected("fork", "the PR comes from a fork")
    check_identity(author, event, commits)

    if author == DEPENDABOT:
        policy = dependabot_policy(event.dependencies_json)
    elif author == AIKIDO:
        policy = aikido_policy(pr["title"])
    else:
        policy = claude_policy([label["name"] for label in pr["labels"]])
    check_files(files, policy)
    return policy


def main() -> int:
    repo = os.environ["REPO"]
    number = os.environ["PR_NUMBER"]
    event = Event(
        repo=repo,
        head_sha=os.environ["HEAD_SHA"],
        action=os.environ.get("EVENT_ACTION", ""),
        actor=os.environ.get("EVENT_ACTOR", ""),
        dependencies_json=os.environ.get("DEPENDABOT_DEPENDENCIES_JSON", ""),
    )
    try:
        policy = evaluate(
            event,
            gh_api(f"repos/{repo}/pulls/{number}"),
            gh_api_list(f"repos/{repo}/pulls/{number}/commits"),
            gh_api_list(f"repos/{repo}/pulls/{number}/files"),
        )
    except Rejected as e:
        print(f"Not approving: {e}")
        return 0
    print(f"Approving: {policy.summary}.")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write("approved=true\n")
        output.write(f"summary={policy.summary}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

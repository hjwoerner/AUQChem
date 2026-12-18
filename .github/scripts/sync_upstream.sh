#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Keep this fork's Euler branch on the newest upstream AUQChem release: rebase the fork's own commits onto the newest
# upstream release tag (vX.Y.Z), run upstream's own checks, and only then publish the branch and a vX.Y.Z-euler tag.
# Usage: sync_upstream.sh [--push] [--tag vX.Y.Z]      (without --push: rebase + checks locally, publish nothing)
# Exit: 0 synced or already current, 3 rebase conflict, 4 checks failed, 2 setup error. Nothing is pushed unless all pass.
# Once upstream contains an identical fork commit, the rebase drops it; a reworked upstream version gives a conflict
# (exit 3) for a person to resolve.
set -euo pipefail
UPSTREAM_URL=${UPSTREAM_URL:-https://github.com/fedefirefox/AUQChem.git}
BRANCH=${BRANCH:-euler}
PY=${AUQ_PY:-python3}
PUSH=0; TAG=""
while [[ $# -gt 0 ]]; do
  case $1 in
    --push) PUSH=1; shift ;;
    --tag) TAG=$2; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
out() { [[ -n ${GITHUB_OUTPUT:-} ]] && echo "$1" >> "$GITHUB_OUTPUT"; echo "sync: $1"; }

[[ $(git rev-parse --abbrev-ref HEAD) == "$BRANCH" ]] || { echo "check out $BRANCH first" >&2; exit 2; }
[[ -z $(git status --porcelain --untracked-files=no) ]] || { echo "working tree not clean" >&2; exit 2; }
git remote get-url upstream >/dev/null 2>&1 || git remote add upstream "$UPSTREAM_URL"
git fetch --quiet upstream '+refs/tags/*:refs/upstream-tags/*'      # own namespace: never mixes with the fork's tags

releases() { git for-each-ref --sort=-version:refname --format='%(refname:strip=2)' 'refs/upstream-tags/v*' |
             grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true; }
[[ -n $TAG ]] || TAG=$(releases | head -n 1)
[[ -n $TAG ]] || { echo "no upstream release tags found" >&2; exit 2; }
target=refs/upstream-tags/$TAG
git rev-parse -q --verify "$target^{commit}" >/dev/null || { echo "upstream has no tag $TAG" >&2; exit 2; }
out "upstream_tag=$TAG"

if git merge-base --is-ancestor "$target" HEAD; then out "status=current"; exit 0; fi
base=""
for t in $(releases); do
  if git merge-base --is-ancestor "refs/upstream-tags/$t" HEAD; then base=$t; break; fi
done
[[ -n $base ]] || { echo "no upstream release in the history of $BRANCH" >&2; exit 2; }
old=$(git rev-parse HEAD)
echo "sync: rebasing $BRANCH from $base onto $TAG ($(git rev-list --count "refs/upstream-tags/$base..HEAD") own commits)"
# A plain rebase onto the release (not --onto): git then drops fork commits whose patch is already in the release.
if ! git rebase --quiet "$target"; then
  git rebase --abort || true
  out "status=conflict"; out "base_tag=$base"; exit 3
fi

checks_ok=1
grep -q PARTITION_MODE skills/hpc-s3df/scripts/auqjob/auqjob/siteconf.py || { echo "PARTITION_MODE missing"; checks_ok=0; }
grep -q WAIT_OK_EXTRA skills/hpc-s3df/scripts/auqjob/auqjob/guard.py || { echo "WAIT_OK_EXTRA missing"; checks_ok=0; }
"$PY" tests/integration/check_docs.py || checks_ok=0
"$PY" tests/integration/licence_check.py --public || checks_ok=0
bash tests/integration/privacy_grep.sh || checks_ok=0
AUQ_PY=$PY bash tests/run_all.sh || checks_ok=0
if (( ! checks_ok )); then
  git reset --quiet --hard "$old"
  out "status=checks-failed"; out "base_tag=$base"; exit 4
fi

if (( PUSH )); then
  git push --force-with-lease="$BRANCH:$old" origin "$BRANCH"
  etag="$TAG-euler"
  if git ls-remote --exit-code --tags origin "refs/tags/$etag" >/dev/null 2>&1; then
    echo "sync: tag $etag already exists, not moved"
  else
    git tag -a "$etag" -m "AUQChem $TAG with the Euler site options (rebased from $base)" && git push origin "refs/tags/$etag"
  fi
fi
out "status=synced"; out "base_tag=$base"

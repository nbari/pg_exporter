#!/usr/bin/env sh
set -eu

# Apply the git identity and signing settings that scripts/dev-up forwards
# (GIT_USER_NAME, GIT_USER_EMAIL, GIT_SIGNING_KEY). Every one is optional: without
# the variable, the matching setting is left as your dotfiles or `git config` made
# it. sshpod itself never writes git configuration; `sshpod ssh --git-identity`
# supplies a missing user.name and user.email for one session without this script.

if [ "${GIT_USER_NAME:-}" != "" ]; then
    git config --global --replace-all user.name "$GIT_USER_NAME"
fi

if [ "${GIT_USER_EMAIL:-}" != "" ]; then
    git config --global --replace-all user.email "$GIT_USER_EMAIL"
fi

# sshpod forwards the client's SSH agent through a socket of its own and names it
# in SSH_AUTH_SOCK for the session. Dotfiles often point IdentityAgent at a socket
# that exists on the workstation only, so tell git's ssh to use the session's agent.
# Dotfiles that set core.sshCommand themselves keep theirs.
if ! git config --global --includes --get core.sshCommand >/dev/null 2>&1; then
    git config --global core.sshCommand "ssh -o IdentityAgent=SSH_AUTH_SOCK"
fi

# Signing is set up only when GIT_SIGNING_KEY is given (scripts/dev-up passes it).
# Without it, as on every container start, the signing settings stay as they are: the
# dotfiles or an earlier explicit run made them, and they may trust more than one key.
signing_key="${GIT_SIGNING_KEY:-}"
# git's own form of a key written out is `key::ssh-ed25519 AAAA...`.
signing_key="${signing_key#key::}"

# Only a public key, written out, is configured: the private key never belongs in the
# container, and a path names a file of another machine.
case "$signing_key" in
ssh-* | ecdsa-* | sk-*) ;;
"") ;;
*)
    echo "configure-git: the signing key is not a public key (ssh-ed25519 AAAA...); signing is not configured." >&2
    signing_key=""
    ;;
esac
case "$signing_key" in
*"PRIVATE KEY"* | *"
"*)
    echo "configure-git: refusing a signing key that is not one line of public key." >&2
    signing_key=""
    ;;
esac

if [ "$signing_key" != "" ]; then
    git config --global --replace-all gpg.format ssh
    # Sign with OpenSSH's own ssh-keygen, which asks the forwarded agent for the
    # signature. A helper named by dotfiles (a 1Password binary, for example) is
    # not installed in the container.
    git config --global --replace-all gpg.ssh.program "$(command -v ssh-keygen || printf '%s' ssh-keygen)"
    # `key::` says that this is the key itself. Without it git takes only a value that
    # starts with `ssh-` for a key, and an `ecdsa-` or `sk-` one for the path of a file.
    git config --global --replace-all user.signingkey "key::$signing_key"
    git config --global --replace-all commit.gpgsign true

    # Trust the key for verification as well. An allowed-signers file that is set up
    # already keeps its entries; the key is added to it when it is not there yet.
    allowed_signers="$(git config --global --includes --get gpg.ssh.allowedSignersFile 2>/dev/null || true)"
    case "$allowed_signers" in
    "") allowed_signers="$HOME/.config/git/allowed_signers" ;;
    \~/*) allowed_signers="$HOME/${allowed_signers#??}" ;;
    esac
    mkdir -p "$(dirname "$allowed_signers")"
    if ! grep -qF -- "$signing_key" "$allowed_signers" 2>/dev/null; then
        printf '%s %s\n' "${GIT_USER_EMAIL:-$(git config --global --includes --get user.email 2>/dev/null || printf '%s' '*')}" "$signing_key" >>"$allowed_signers"
    fi
    git config --global --replace-all gpg.ssh.allowedSignersFile "$allowed_signers"
fi

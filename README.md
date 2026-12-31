# PlayON Worldwide Source Discovery

A scheduled, multi-forge discovery index for **publicly discoverable** IPTV playlist repositories and playlist-file metadata. It is a research/quarantine system, not a redistribution or rights-verification system.

## Coverage
- GitHub repository search and repository trees
- GitLab public projects and repository trees
- Codeberg / Forgejo public repositories and trees
- Bitbucket public repositories and source trees
- Country-aware discovery terms: Bangladesh, India and worldwide regions/countries
- Repeated scheduled scans, pagination, deduplication, provenance and change tracking

## Safety boundary
- Discovery does not imply permission to rebroadcast. Never publish a discovered stream without rights/authorization checks.
- Extracted URLs remain **unverified**. No automatic promotion to PlayON Active.
- Credential-bearing, private-network, localhost and obvious adult/restricted candidates are quarantined or skipped.
- No cookies, passwords, tokens, headers or account-bound URLs are stored.
- Public repository visibility is not proof that its streams are lawful or stable.
- This tool indexes public repository/file metadata and candidate URLs; it does not guarantee that every repository on the internet can be found.

## Run
GitHub Actions runs every six hours and can also be started manually. It commits database changes back to this repository. No paid service is required. GitHub-hosted Actions quotas and API rate limits still apply.

## Databases
- data/repositories.json — discovered repositories and last-seen timestamps
- data/playlist_files.json — playlist-like files found in repositories
- data/streams_unverified.json — candidate stream URLs, source provenance and review state
- data/quarantine.json — rejected or sensitive candidates (URLs redacted)

## Local
Python 3.11+
`pip install -r requirements.txt`
`python discovery.py`

This project intentionally does not create or update any PlayON Active playlist.

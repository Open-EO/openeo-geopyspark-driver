# Guidance for AI coding agents

This file is for AI coding agents (e.g. Claude Code, GitHub Copilot, Cursor,
Codex, aider, ...) working in this repository. If you are such an agent,
please follow the guidance below.

## Where to find things

- Code style tidiness is managed through `pre-commit`
  (see [`.pre-commit-config.yaml`](.pre-commit-config.yaml)):
  e.g. `black`-compatible formatting, import sorting, whitespace cleanups, ...
  Make sure `pre-commit` is in the loop (e.g. by running `pre-commit run`)
  when constructing commits or pull requests.
  Only let it touch the files of your change (e.g. `pre-commit run --from-ref origin/master --to-ref HEAD`
  or on staged files), never `--all-files` followed by `git add -A`:
  that commits unrelated whitespace/formatting changes (and can break tests that compare against reference files).
  Review `git diff --stat` before committing.
- The unit test suite is `pytest` based and lives under `tests/`.
  Add or update tests accordingly for newly added features, subcomponents or behavior changes.
- User-facing and other non-trivial changes should get an entry in `CHANGELOG.md` under the
  first section (usually marked with `In progress`),
  per the existing [Keep a Changelog](https://keepachangelog.com)
  format used in that file.
  Append new entries at the *bottom* of the section, not the top.
  Keep entries short: a single concise line, ideally with a link to the related issue.

### Key dependencies

This project interfaces with Scala code maintained on the develop branch of https://github.com/Open-EO/openeo-geotrellis-extensions/
OpenEO functionality that is agnostic to the underlying processing engine is 
implemented in https://github.com/Open-EO/openeo-python-driver.

### Technical documentation

Technical documentation is maintained in the `docs/` folder. This includes relevant
information for grounding of implementation plans. 

Important design decisions can be elaborated in this documentation.

### Key dependencies

This project interfaces with Scala code maintained on the develop branch of https://github.com/Open-EO/openeo-geotrellis-extensions/
OpenEO functionality that is agnostic to the underlying processing engine is 
implemented in https://github.com/Open-EO/openeo-python-driver.

### Technical documentation

Technical documentation is maintained in the `docs/` folder. This includes relevant
information for grounding of implementation plans. 

Important design decisions can be elaborated in this documentation.

## Scope of changes

- Keep feature branches and pull requests focused on a single, well-scoped change.
  Avoid drive-by refactors or unrelated fixes bundled into the same pull request.
- Don't introduce new dependencies or broad API changes without clear
  justification.

## Motivation

Reviewing a pull request takes maintainer time regardless of who or what wrote it, so
every pull request should be traceable to a genuine need:

- Link the existing GitHub issue(s) it addresses, or, if there isn't one,
  describe the concrete real-world openEO/earth-observation use case or
  bug that motivates the change.
- Don't open pull requests to solve problems invented by scanning the
  codebase for generic "possible improvements" (style nits, speculative
  abstractions, unrequested refactors) without a concrete underlying need.
  This applies whether the pull request is initiated by a human prompting an agent
  or by an agent operating autonomously.
  "My AI agent found something to fix" is not, by itself, sufficient motivation.

## Disclosure

This project welcomes AI-assisted contributions, but as maintainers we
want to be able to weigh a pull request appropriately, so please help us do that:

- If you are an AI agent authoring or substantially contributing to a
  commit or pull request, say so in the pull request description
  (e.g. "This PR was drafted with the help of $TOOL_OR_AGENT_NAME").
  A short note is enough, no need for elaborate disclaimers.
- Human contributors using AI assistance (autocomplete, chat-based
  coding agents, etc.) are likewise encouraged to mention it in the pull request
  description when the assistance was substantial.
- Regardless of how a change was produced, the person opening the pull request is
  expected to understand the change, be able to explain the reasoning
  behind it, and respond to review feedback on it.

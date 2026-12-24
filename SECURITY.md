# Security

## Reporting a problem

Please report a vulnerability privately, through GitHub's "Report a vulnerability" on this repository's Security tab, and not in a public issue. Say what you found, which version, and how to reproduce it. We will answer, and agree a date with you before anything is made public.

## What to expect of the library

- **The log is trusted input.** Whoever can append to it chooses what is created when a run resumes. The saver reads state through an allow-list of classes (`allowedStateClasses`), but keep write access to the log's tables narrow: see "Trusting the log" in [docs/user-guide.md](docs/user-guide.md).
- **The library logs nothing** itself. What it reports goes through `Telemetry` and `RunnerListener`, which you supply. Run ids appear in span attributes and failure text can appear in the queue, so do not put personal data in run ids.
- **Erasure marks** are an unsalted hash of the log id: ids that are guessable, such as an email address, can be confirmed from a mark.

## Supported versions

There is no release yet. Once there is, the latest minor version is supported.

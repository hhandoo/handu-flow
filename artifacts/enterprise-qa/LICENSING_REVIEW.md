# Licensing review of handu-flow

- Date: 2026-12-24. Code: `dev` at 7399456 plus uncommitted QA fixes.
- Scope: outbound licence (MIT, public on GitHub and PyPI) and every inbound dependency.
- Deployment model: source distribution of a library. Nothing third-party is bundled.
- Method: the steps of the public `oss-review` instructions of Anthropic's
  `claude-for-legal` repository. The plugin itself was not available in the session, and
  no practice profile or company licence policy was given.
- **Status: automated first-pass review for a lawyer to check. Not legal advice.**

## Result

MIT is a sound choice and correctly declared. No copyleft, source-available or
unknown licence reaches users through the package or its `spark` extra. The owner
has confirmed ownership; the main open point is the name (below).

## What users receive

| Component | How | Licence | Class | Risk |
|---|---|---|---|---|
| handu-flow | wheel, sdist | MIT; `LICENSE` in both, `License-Expression: MIT` | permissive | low |
| `CODE_OF_CONDUCT.md` | sdist, repository | CC BY 4.0 (Contributor Covenant 2.1, adapted) | permissive, credit needed | fixed, see below |
| PyYAML 6.0.5 | required dependency | MIT | permissive | low |
| pyspark 4.3.0 | `spark` extra | Apache-2.0 | permissive | low |
| delta-spark 4.5.0 | `spark` extra | Apache-2.0, has a NOTICE | permissive | low |
| py4j 0.10.9.9 | through pyspark | BSD | permissive | low |
| importlib-metadata 8.7.1, zipp 4.1.2 | through delta-spark | Apache-2.0, MIT | permissive | low |

pip downloads these from their own publishers, so handu-flow does not redistribute them
and needs no NOTICE file. **That changes if a Docker image, fat archive or vendored copy
is ever shipped**: it must then carry their licence texts and Delta's and Spark's NOTICE.

## Development tools only (never shipped)

All permissive, except:

- certifi and pathspec: MPL-2.0 (weak copyleft, per file). Used unmodified.
- docutils: mostly public domain, with some BSD and GPL files. Used through twine only.
- MkDocs (BSD) and Material for MkDocs (MIT): from PyPI metadata; not installed here.

None places a duty on handu-flow, because none is distributed or modified.

## Fixed in this review

1. `CODE_OF_CONDUCT.md` credited the Contributor Covenant but did not name its licence or
   say that the text was changed, which CC BY 4.0 asks for. The upstream repository was
   under CC BY 4.0 when 2.1 was current. Version 3.0 is CC BY-SA 4.0: do not copy from it
   without a new check.
2. `README.md` had no statement that the project is independent of Apache, Delta Lake and
   Databricks. ASF policy allows use of its names to identify its products, without
   suggesting endorsement (apache.org/foundation/marks, read 2026-12-24).

## Open points for the owner

1. **Who owns the code: answered.** The owner stated on 2026-12-24 that all of it is
   theirs and that no employer or client has a claim. No contract was reviewed. The MIT grant is only valid from the owner.
   If any of it was written in working hours, on an employer's or client's equipment, or
   relates to their business, an employment or client contract may give them the rights.
   Ask again if that ever changes.
2. **Earlier authors.** Commits appear as "handu", "harsh" and "Harsh Handoo". Covered by
   the same statement.
3. **AI-assisted code.** 109 of 154 commits are authored by an AI assistant. In some
   countries, the United States included, purely machine-generated text may have no
   copyright [general knowledge, verify]. That does not stop anyone from using the
   library, but could make it harder to enforce the MIT terms on those parts. Keep the
   history as it is, keep a record of human design and review, and check the assistant's
   terms on ownership of output.
4. **The name.** No trademark search was made for "handu-flow". Do one before spending on
   the brand.
5. **Outside contributions.** CONTRIBUTING.md licenses them under MIT, which is enough for
   a small project. A sign-off rule (DCO) would add a record of the right to contribute.
6. **Patents.** MIT has no express patent grant; Apache-2.0 has. Some companies ask for
   it. Optional; releases already made stay MIT.

## Limits

- Licences come from the packages' metadata, with licence files present; full texts were
  not read line by line. Version ranges may resolve to other versions later.
- No similarity scan against public code was made. A text search for copied-code markers
  (copyright lines, "adapted from", Stack Overflow, gists) found only the Code of Conduct.
- A pattern scan of the whole git history for keys and tokens found one test placeholder
  and no credential. It is not proof that there are none.
- Not covered: export control, data protection, the EU Cyber Resilience Act, and
  contracts.

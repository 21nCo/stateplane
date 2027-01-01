# Drive grep

Grep returns one match per matching line in unsigned UTF-8 path order, then line order. Paths are relative to the collection. Line numbers start at one. Lines end at LF or CRLF. A file ending in a newline has no extra trailing line. Excerpts begin at the start of the line when the first matching offset fits in the excerpt, and otherwise begin at that offset. UTF-8 byte limits preserve whole code points.

The scan opens only files with verified heads, even if a pending or failed head has an older verified version. It accepts `text/*`, `application/json` and `application/xml` media types with optional parameters. Pending and failed heads, oversized files, other media types, malformed UTF-8 and text containing NUL contribute to `skipped`. Tombstones and their descendants are outside the live traversal. Each content read selects the listed version explicitly, consumes it through EOF and rechecks visibility and path before returning matches.

## Pattern syntax

Literal mode searches for a nonempty sequence within each line. Regex mode accepts concatenated atoms with an optional leading `^` and trailing `$`.

- An atom may be a literal Unicode scalar, `.` for one scalar in a line, or a character class such as `[abc]`, `[a-z]` or `[^abc]`. Ranges use inclusive Unicode scalar order. Escape literal brackets and class hyphens.
- Each atom may have one quantifier, `?` for zero or one, `*` for zero or more, or `+` for one or more.
- Escapes include `\d` for ASCII digits, `\w` for ASCII letters, digits and underscore, `\s` for ASCII space and codes 9 through 13, and `\t`, `\r`, `\n` for the corresponding characters. A backslash can also quote any of `\ . [ ] ^ $ ? * + ( ) | { } -`.
- Empty regexes and zero-width matches are accepted. With `multiline`, anchors apply to each line. By default anchors apply to the first and last lines of the file. Pattern matching is line-local in both modes. `ignoreCase` folds ASCII letters in both modes. Other Unicode scalars match exactly.

Groups, alternation, counted repetition, repeated or lazy quantifiers, lookaround, backreferences, and other escapes return `INVALID_ARGUMENT`. Raw CR and LF are rejected in regex patterns. The pattern cap applies to UTF-8 bytes. Literal matching uses Knuth–Morris–Pratt. Regex matching keeps a bounded set of forward states per input position and uses O(pattern length × text length) time and O(pattern length) matcher space. Periodic yields let the deadline timer run in a Workers isolate.

## Budget behavior

The default per-file cap is 5 MiB. Every visited file counts toward the file limit, including skipped files. Bodies opened for inspection charge their whole size against total bytes. The scan stops with `complete: false` at the file, total byte, match, or time limit. A file that would exceed the remaining total bytes is left unopened. Pattern length is an input limit and excerpt length is a per-result limit. A detected concurrent path or version change can also end the scan with partial results.

The grep deadline bounds the response and cancels metadata transactions and open streams. The injected read signature has no per-read cancellation argument. If a content open finishes after the grep deadline, its returned stream is cancelled on arrival.

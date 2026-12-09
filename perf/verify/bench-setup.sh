#!/usr/bin/env bash
# Timed-region setup gate (`mixed-load-clone-share`, 2026-12-09 audit).
#
# A `bench_with_setup` / `ab_pair` body must borrow the setup-built input; the
# per-execution clone that an owning terminal needs belongs to
# `bench_with_setup_mut` / `ab_pair_mut`, whose harness performs the copy and
# reports its share of the estimate. A `.clone()` on the body's own input
# binding is a per-run `memcpy` inside the timed region that no row accounts
# for: the 2026-12-09 hand audit found 3 such rows of 246 (0.63 % of the @1K
# cell, 14.6 % of the @100K cell), so this script mechanizes the audit.
#
# Signal, deliberately narrow (a false negative is tolerable, a false positive
# would gate clean code): a clone-family method (`.clone()`, `.to_vec()`,
# `.to_owned()`) whose receiver is a name bound by the body closure's own
# parameter pattern, in every `bench_with_setup{,_mut}` / `ab_pair{,_mut}`
# registration under crates/youpipe/benches. Helper-function clones and clones
# of captured handles are out of reach by design. Rows whose caliber IS per-run
# construction bind no input at all and are invisible to the signal: a
# `bench_fn` registration has no setup/body split (`pool_reuse`'s transient
# pools, `channel_bench`'s channel plus thread spawns), and a unit-input body
# (`|| ()` + `|()|`) materializes its input rather than copying it
# (`sync_vs_rayon`'s `range_input` / `range_gen` / filter twins).
#
# The allowlist below carries a reason per entry: a cheap handle clone is not
# an input copy. Anything else that trips is the defect.
#
# Exit: 0 clean, 1 a body clones its input, 2 the scan failed (a registration
# whose body is not a closure literal cannot be inspected; pass a closure so
# the gate can read its input binding).
#
# Usage: perf/verify/bench-setup.sh
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

# python3 for the tokenizer below: the registration bodies are closures over
# multi-line argument lists, so finding the body parameter pattern needs
# paren/brace balancing with comments and strings masked out.
python3 - crates/youpipe/benches/*.rs <<'PY'
import re
import sys
from pathlib import Path

# Rows whose body clones a cheap handle rather than the input payload. Keyed by
# the registration id literal (the `<name>` in `common::id("<name>", ..)`), so
# a row stays matched when it gains a size.
ALLOW = {
    "pool_reuse/prebuilt_pool8":
        "with_compute_pool takes the pool handle by ownership; the clone is a refcount bump",
    "fused_oversubscribe/fused_oversub_2x":
        "with_compute_pool takes the pool handle by ownership",
    "fused_oversubscribe/fused_oversub_4x":
        "with_compute_pool takes the pool handle by ownership",
    "sync_nested_on_pool/youpipe_nested_single":
        "the submitted job moves the pool handle into with_compute_pool",
    "sync_nested_on_pool/youpipe_nested_saturated":
        "the submitted jobs move the pool handle into with_compute_pool",
}

# The tree carries ~90 bodies; a floor keeps parser rot from passing the gate
# silently.
MIN_BODIES = 60

CONSTRUCTORS = ("bench_with_setup_mut", "bench_with_setup", "ab_pair_mut", "ab_pair")
OPEN = "([{"
CLOSE = ")]}"


def fail(msg):
    """Exit 2: the scan itself could not run, distinct from a violation."""
    print(f"bench-setup.sh: {msg}", file=sys.stderr)
    sys.exit(2)


def mask(src):
    """Replace comments and string/char literal contents with spaces."""
    out = list(src)
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if src.startswith("//", i):
            while i < n and src[i] != "\n":
                out[i] = " "
                i += 1
        elif src.startswith("/*", i):
            depth = 1
            out[i] = out[i + 1] = " "
            i += 2
            while i < n and depth:
                if src.startswith("/*", i):
                    depth += 1
                    out[i] = out[i + 1] = " "
                    i += 2
                elif src.startswith("*/", i):
                    depth -= 1
                    out[i] = out[i + 1] = " "
                    i += 2
                else:
                    if src[i] != "\n":
                        out[i] = " "
                    i += 1
        elif c == '"':
            out[i] = " "
            i += 1
            while i < n:
                if src[i] == "\\":
                    out[i] = out[i + 1] = " "
                    i += 2
                elif src[i] == '"':
                    out[i] = " "
                    i += 1
                    break
                else:
                    if src[i] != "\n":
                        out[i] = " "
                    i += 1
        elif c == "'":
            char_lit = re.match(r"'(\\.|[^\\'])'", src[i:])
            if char_lit:
                for k in range(i, i + char_lit.end()):
                    out[k] = " "
                i += char_lit.end()
            else:
                i += 1  # lifetime
        else:
            i += 1
    return "".join(out)


def split_args(text, open_idx):
    """Split the argument list starting at `text[open_idx] == '('`."""
    depth = 0
    args = []
    cur = []
    i = open_idx
    while i < len(text):
        c = text[i]
        if c in OPEN:
            depth += 1
            if depth == 1:
                i += 1
                continue
            cur.append(c)
        elif c in CLOSE:
            depth -= 1
            if depth == 0:
                last = "".join(cur)
                if last.strip():
                    args.append(last)
                return args
            cur.append(c)
        elif depth == 1 and c == ",":
            args.append("".join(cur))
            cur = []
        elif depth == 1 and c == "|" and "".join(cur).strip() in ("", "move"):
            # A closure's parameter list: its commas are not argument separators.
            close = text.index("|", i + 1)
            cur.append(text[i:close + 1])
            i = close + 1
            continue
        else:
            cur.append(c)
        i += 1
    raise ValueError(f"unbalanced argument list at offset {open_idx}")


def body_bindings(body):
    """Names bound by the body closure's parameter pattern, plus the tail."""
    s = body.lstrip()
    if s.startswith("move"):
        s = s[4:].lstrip()
    if not s.startswith("|"):
        return None
    close = s.find("|", 1)
    if close < 0:
        return None
    parts = []
    cur = ""
    depth = 0
    for c in s[1:close]:
        if c in OPEN:
            depth += 1
            cur += c
        elif c in CLOSE:
            depth -= 1
            cur += c
        elif c == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += c
    parts.append(cur)
    names = []
    for part in parts:
        # Cut the `: &Type` annotation at top level.
        depth = 0
        pattern = ""
        for c in part:
            if c in OPEN:
                depth += 1
            elif c in CLOSE:
                depth -= 1
            if c == ":" and depth == 0:
                break
            pattern += c
        names += re.findall(r"[A-Za-z_][A-Za-z0-9_]*", pattern)
    return names, s[close + 1:]


def is_registration(masked, start):
    """`tourbillon::` and bare calls are constructors; the builder's `.ab_pair(` is not."""
    return not masked[:start].rstrip().endswith(".")


def row_id(src, start):
    literal = re.search(r'"([^"\\]*)"', src[start:start + 400])
    return literal.group(1) if literal else "?"


def main(files):
    if not files:
        fail("no bench sources matched")
    violations = []
    allow_used = set()
    bodies = 0
    for f in files:
        src = Path(f).read_text()
        masked = mask(src)
        for m in re.finditer(r"(?<![A-Za-z0-9_])(%s)\s*\(" % "|".join(CONSTRUCTORS), masked):
            if not is_registration(masked, m.start()):
                continue
            open_idx = m.end() - 1
            args = split_args(masked, open_idx)
            if len(args) < 3:
                fail(f"{f}:{src[:m.start()].count(chr(10)) + 1}: "
                     f"{m.group(1)} has no body argument")
            for body in args[2:]:
                bodies += 1
                parsed = body_bindings(body)
                line = src[:m.start()].count("\n") + 1
                if parsed is None:
                    fail(f"{f}:{line}: {m.group(1)} body is not a closure literal, "
                         f"the gate cannot read its input binding")
                names, tail = parsed
                for name in names:
                    if name.startswith("_"):
                        continue
                    hit = re.search(
                        r"(?<![A-Za-z0-9_])%s\s*\.\s*(clone|to_vec|to_owned)\s*\(" % re.escape(name),
                        tail)
                    if hit is None:
                        continue
                    id_literal = row_id(src, m.start())
                    if id_literal in ALLOW:
                        allow_used.add(id_literal)
                        continue
                    mut_form = m.group(1).removesuffix("_mut") + "_mut"
                    violations.append(
                        f"{f}:{line}: {m.group(1)} body clones its input binding "
                        f"(`{name}.{hit.group(1)}()`, row `{id_literal}`); register through "
                        f"{mut_form}, whose harness performs and reports the per-execution "
                        f"clone, or keep the copy in the setup closure")
    if bodies < MIN_BODIES:
        fail(f"only {bodies} registration bodies found (floor {MIN_BODIES}); "
             f"the scan no longer sees the registrations")
    stale = sorted(set(ALLOW) - allow_used)
    for id_literal in stale:
        print(f"bench-setup.sh: note: allowlist entry `{id_literal}` matches nothing "
              f"(the row no longer clones a handle, drop it)", file=sys.stderr)
    if violations:
        for v in violations:
            print(v)
        raise SystemExit(f"bench-setup.sh: {len(violations)} body-side input clone(s)")
    print(f"bench-setup.sh: {bodies} registration bodies scanned, no body-side input clone "
          f"({len(allow_used)} allowlisted handle clone rows)")


try:
    main(sys.argv[1:])
except ValueError as err:
    fail(f"scan failed: {err}")
PY

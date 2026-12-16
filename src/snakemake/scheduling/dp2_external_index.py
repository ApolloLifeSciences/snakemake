"""Map raw external files to concrete waiting normalized DAG inputs.

The raw pattern may contain fewer wildcards than the normalized pattern.
Constraints embedded in the raw pattern (e.g. {mode,[BCD]}{cycle,\\d+})
are reused while parsing the normalized pattern.
"""

import os
import re
from collections import defaultdict

_CONSTRAINED_WILDCARD = re.compile(r"\{([A-Za-z_]\w*),([^{}]+)\}")


def _canonical(path):
    return os.path.normcase(os.path.abspath(os.fspath(path)))


def _propagate_constraints(source_pattern, normalized_pattern):
    """Use explicit raw wildcard constraints to parse matching DAG wildcards."""
    for name, constraint in _CONSTRAINED_WILDCARD.findall(source_pattern):
        normalized_pattern = normalized_pattern.replace(
            "{" + name + "}", "{" + name + "," + constraint + "}"
        )
    return normalized_pattern


class DP2ExternalIndex:
    """Build a per-template dictionary keyed by shared raw/normalized wildcards."""

    def __init__(self, external_sources, waiting_paths, regex_from_filepattern):
        flags = re.IGNORECASE if os.name == "nt" else 0
        waiting = {_canonical(p) for p in waiting_paths}
        grouped = defaultdict(list)
        for path, info in external_sources.items():
            canonical_path = _canonical(path)
            if info and canonical_path in waiting:
                src = _canonical(info["source_pattern"])
                norm = _canonical(info["normalized_pattern"])
                grouped[(src, norm)].append(canonical_path)

        self.matchers = []
        self.watch_roots = set()
        for (src_pattern, norm_pattern), normalized_paths in grouped.items():
            constrained_norm = _propagate_constraints(src_pattern, norm_pattern)
            norm_re = re.compile(regex_from_filepattern(constrained_norm), flags)
            src_re = re.compile(regex_from_filepattern(src_pattern), flags)
            shared = tuple(sorted(set(src_re.groupindex) & set(norm_re.groupindex)))
            lookup = {}
            for path in normalized_paths:
                matched = norm_re.fullmatch(path)
                if matched is None:
                    raise ValueError(
                        "Normalized external path does not match normalized_pattern: "
                        f"{path!r} vs {constrained_norm!r}"
                    )
                captures = matched.groupdict()
                key = tuple(captures[name] for name in shared)
                existing = lookup.get(key)
                if existing is not None and existing != path:
                    raise ValueError(
                        "Ambiguous external source mapping: "
                        f"{existing!r} and {path!r} share raw source key "
                        f"{dict(zip(shared, key))!r}. "
                        "The source filename must distinguish the expected images."
                    )
                lookup[key] = path
            self.matchers.append((src_re, shared, lookup))
            # Static part of the path before the first filename wildcard.
            brace = src_pattern.find("{")
            literal = src_pattern if brace < 0 else src_pattern[:brace]
            self.watch_roots.add(os.path.dirname(literal.rstrip(os.sep)) if not literal.endswith(os.sep) else literal.rstrip(os.sep))

    def resolve(self, raw_path):
        raw_path = _canonical(raw_path)
        matches = set()
        for src_re, shared, lookup in self.matchers:
            match = src_re.fullmatch(raw_path)
            if match is not None:
                key = tuple(match.group(name) for name in shared)
                normalized = lookup.get(key)
                if normalized is not None:
                    matches.add(normalized)
        if len(matches) > 1:
            raise ValueError(
                f"Raw file {raw_path!r} resolves ambiguously to {sorted(matches)!r}"
            )
        return next(iter(matches), None)

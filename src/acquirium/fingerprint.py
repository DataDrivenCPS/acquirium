"""Identify the calculation a transform class performs, apart from the code it ships with.

Capture (``acquirium.capture``) packs a transform's whole file and every
local module it imports: that bundle is what a worker runs, and it is kept
byte for byte. Several transforms can share one file, so the bundle changes
whenever any of them is edited. The fingerprint narrows identity to what can
change this transform's results: the definitions it reaches from its class,
in the modules of its bundle, and the installed distributions those
definitions use. The server computes it from the captured files when it
installs or previews a transform, and keeps an installed transform's wrapper
while the fingerprint and runtime stay the same (``Transforms._function``).

How the definitions are found
-----------------------------

Each module of the bundle is parsed once into its top-level statements,
leaving out an ``if __name__ == "__main__":`` block, which never runs on a
worker. A statement that only defines names (``def``, ``class``,
``import``, or an assignment to plain names) belongs to the names it binds.
Tracking starts at the transform's class, and for every tracked statement:

1. every global name it reads is resolved in its module: to the statements
   that bind it there, which are tracked in turn; to a builtin; or to a
   name bound inside the statement itself;
2. a name bound by an import is followed into what it imports. A local
   module's attribute (``helpers.remove_outliers``, or ``from helpers import
   remove_outliers``) tracks that one definition there. A distribution is
   recorded by name; the server pins its version. The standard library and
   Acquirium belong to the runtime, which the wrapper pins as a whole.

Every other top-level statement (a configuration call, a loop, a
conditional import, an assignment to an attribute or an item) can change
any definition as the module loads. Those statements are tracked for every
transform whose bundle executes their module, which is the transform's file
and each module it imports at load time or reaches by tracking. So is an
import no code of its module reads, of an installed distribution: it is
there for what importing does (registering a plugin, say), so the
distribution is recorded for every such transform.

A definition can run code as the module loads too: an assignment's value,
a class body, decorators and default arguments. That code can change any
object of the bundle it can reach: objects it passes to a call, the object
whose method it calls, what a local function or decorator it calls can
reach (including names it declares ``global``), and anything it stores
into. Library code is assumed to change nothing of the bundle but the
arguments it is given, and constructing a local class runs nothing of the
bundle unless the class defines a construction hook, a decorator or a
metaclass. Such a definition is tracked for a transform when what it can
reach, found by the same tracking from those starting points, shares a
statement other than an import with what the transform tracks.

The fingerprint hashes the normalized syntax trees (``ast.dump`` without
source positions) of the tracked statements, with the transform's name and
calling convention and the names of the distributions it uses. Comments and
formatting are not in the tree, so they change nothing; renaming a local
variable or rewriting an expression does. When a transform's tracked
statements only define names once each, without running code that reaches
the bundle as the module loads, their order cannot change what they
compute: each definition is hashed by its own statements, so moving one
within its file changes nothing. Otherwise, when a tracked name is bound
more than once or a tracked statement has effects, order can matter
(``X = 1; VALUE = X; X = 2``), and every module the transform tracks is
hashed in source order, with the imports that load its local modules. The
manifest beside it lists each tracked definition's own digest, so a
preview can name the definitions that changed.
"""

from __future__ import annotations

import ast
import builtins
from functools import lru_cache
from hashlib import sha256
from importlib import util
from pathlib import Path
import sys

from acquirium.capture import _distribution
from acquirium.internals.atomic_file import canonical_json

# Names a module has without binding them.
_IMPLICIT = set(dir(builtins)) | {
    "__name__", "__file__", "__doc__", "__spec__", "__loader__", "__package__",
    "__path__", "__builtins__", "__annotations__", "__cached__",
}
# The manifest's names for a module's other top-level statements, for a
# module tracked whole, and for the order of its tracked statements.
TOP_LEVEL = "(top level)"
WHOLE = "(whole module)"
ORDER = "(statement order)"
# Methods through which constructing or subclassing a class runs its code.
_HOOKS = {"__init__", "__new__", "__call__", "__init_subclass__", "__post_init__",
          "__set_name__", "__class_getitem__"}


def fingerprint(function, read) -> dict:
    """The manifest of a captured Python function's calculation.

    ``function`` is a ``PythonFunction.to_dict()`` spec, and ``read(spec)``
    returns the verified bytes of its file or of one of its helpers.
    Returns ``{"fingerprint", "definitions", "distributions", "widened"}``:
    the hex digest; per module file, each tracked definition's digest; the
    distributions the definitions import; and why any module is tracked
    whole. Raises ``ValueError`` for a dynamic import of a computed name.
    """
    path = Path(function["path"])
    modules = {"": _module("", path.name, read(function), None)}
    for helper in function.get("helpers", ()):
        name, origin = helper["name"], Path(helper["path"])
        package = name if origin.name == "__init__.py" else name.rpartition(".")[0] or None
        label = name.replace(".", "/") + ("/__init__.py" if origin.name == "__init__.py" else ".py")
        modules[name] = _module(name, label, read(helper), package)
    tracker = _Tracker(modules, function["entrypoint"])
    tracker.run()
    return tracker.manifest(function.get("sequential", False))


class _Module:
    """One captured file: its top-level statements and what each binds."""

    def __init__(self, name, label, source, package):
        tree = ast.parse(source)
        self.name, self.label, self.package = name, label, package
        self.statements = [s for s in tree.body if not _main_guard(s)]
        self.dumps = [ast.dump(s, include_attributes=False) for s in self.statements]
        # Top-level name -> indices of the statements that bind it.
        self.binds = {}
        # Indices of the statements that run for every transform.
        self.effects = []
        # Indices of "from ... import *" statements.
        self.stars = []
        for index, statement in enumerate(self.statements):
            for name in _bound(statement):
                self.binds.setdefault(name, []).append(index)
            if not _defines(statement):
                self.effects.append(index)
            if isinstance(statement, ast.ImportFrom) and any(a.name == "*" for a in statement.names):
                self.stars.append(index)
        # Imports none of whose names the module reads anywhere: there for
        # what importing does.
        read = _read_names(tree)
        self.unread_imports = [
            index for index, statement in enumerate(self.statements)
            if isinstance(statement, (ast.Import, ast.ImportFrom))
            and not any(a.name == "*" for a in statement.names)
            and not _bound(statement) & read
        ]


@lru_cache(maxsize=256)
def _module(name, label, source: bytes, package) -> _Module:
    """Parse a module once per distinct source: a reload fingerprints every
    transform of a file from the same bytes. Trackers only read it."""
    return _Module(name, label, source, package)


class _Tracker:
    """Follows definitions from one class through the bundle's modules.

    With ``load`` false it only follows uses from given starting points,
    to find what one statement's load-time code can reach (``touched``).
    """

    def __init__(self, modules, entrypoint, *, load=True):
        self.modules, self.entrypoint, self.load = modules, entrypoint, load
        # Module name -> indices of its tracked statements.
        self.tracked = {name: set() for name in modules}
        # Module name -> tracked top-level names.
        self.names = {name: set() for name in modules}
        self.whole = {}
        self.distributions = set()
        self.executed = {""} if load else set()
        self.pending = []
        # (module, index) -> what the statement's load-time code reaches.
        self._touched = {}

    def run(self):
        if self.entrypoint is not None:
            entry = self.modules[""]
            if self.entrypoint not in entry.binds:
                raise ValueError(f"{entry.label} does not define {self.entrypoint!r} at its top level")
            self.define("", self.entrypoint)
        self.drain()
        # Definitions whose load-time code reaches what the transform tracks
        # join it, until none is left; each brings what it uses.
        while self.load and self.reaching():
            self.drain()

    def drain(self):
        done = set()
        while self.pending or (self.load and self.executed - done):
            while self.pending:
                module, index = self.pending.pop()
                self.analyze(module, index)
            if not self.load:
                continue
            # A module that runs contributes its top-level statements.
            for name in sorted(self.executed - done):
                done.add(name)
                found = self.modules[name]
                for index in found.effects:
                    self.track(name, index)
                for index in found.unread_imports:
                    self.imported_for_effect(name, index)
                for target in _load_imports(found):
                    self.execute(target)

    def imported_for_effect(self, module, index):
        """Record the distributions an import nobody reads loads, and
        track the import with the module's effects."""
        found = self.modules[module]
        external = [target for target in _targets(found.statements[index], found.package)
                    if not self._local(_imported(target, self._local)) and not _runtime(target[1])]
        if external:
            self.track(module, index)
            for target in external:
                self._external(target[1])

    def reaching(self):
        """Track each definition of a running module whose load-time code
        reaches a statement already tracked. Whether any was added."""
        reach = {(module, index) for module, indices in self.tracked.items() for index in indices}
        added = False
        for name in sorted(self.executed):
            for index, statement in enumerate(self.modules[name].statements):
                if index in self.tracked[name] or not _defines(statement):
                    continue
                touched = self.touched(name, index)
                if touched is None or touched & reach:
                    self.track(name, index)
                    added = True
        return added

    def touched(self, module, index):
        """The statements, imports aside, whose objects the load-time code
        of statement ``index`` can reach; ``None`` when that cannot be told,
        which counts as reaching everything."""
        key = (module, index)
        if key not in self._touched:
            seeds = self.seeds(module, index)
            result = frozenset()
            if seeds:
                reach = _Tracker(self.modules, None, load=False)
                try:
                    for name, attributes in seeds:
                        reach.use(module, name, attributes, "load-time code")
                    reach.run()
                except ValueError:
                    result = None
                else:
                    result = frozenset(
                        (name, i) for name, indices in reach.tracked.items() for i in indices
                        if not isinstance(self.modules[name].statements[i], (ast.Import, ast.ImportFrom))
                    )
            self._touched[key] = result
        return self._touched[key]

    def seeds(self, module, index):
        """Where the load-time code of statement ``index`` can reach into
        objects of the bundle, as uses ``(name, attributes)``."""
        found = self.modules[module]
        seeds = []
        for node in _load_time(found.statements[index]):
            if isinstance(node, ast.Call):
                seeds += self.callee(found, node.func)
                for argument in [*node.args, *(keyword.value for keyword in node.keywords)]:
                    seeds += _uses(argument, found.package)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                # A decorator is called with what it decorates, and a class
                # statement runs its bases' subclass hooks and its metaclass.
                for decorator in node.decorator_list:
                    seeds += self.callee(found, decorator)
                if isinstance(node, ast.ClassDef):
                    for base in node.bases:
                        seeds += self.callee(found, base)
                    for keyword in node.keywords:
                        seeds += _uses(keyword.value, found.package)
            elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
                # The AST marks the target as a store, but += can modify
                # the previous value in place through an unrelated alias.
                seeds.append((node.target.id, None))
            elif isinstance(node, (ast.Attribute, ast.Subscript)) and isinstance(node.ctx, (ast.Store, ast.Del)):
                seeds += _uses(node.value, found.package)
        return seeds

    def callee(self, found, function, seen=None):
        """The uses through which calling ``function`` runs code of the
        bundle: none for a builtin, a library, or a local class whose
        construction runs library code only. ``seen`` holds the classes
        already being checked, against a class bound twice."""
        chain = _chain(function)
        if chain is None:
            return _uses(function, found.package)
        root, attributes = chain[0], chain[1:] or None
        if root not in found.binds:
            return [] if root in _IMPLICIT else [(root, attributes)]
        statements = [found.statements[i] for i in found.binds[root]]
        if all(isinstance(s, (ast.Import, ast.ImportFrom)) for s in statements):
            imported = [_imported(target, self._local) for target in _binding_imports(found, root)]
            return [(root, attributes)] if any(map(self._local, imported)) else []
        seen = set() if seen is None else seen
        if attributes is None and all(isinstance(s, ast.ClassDef) and not self.hooks(found, s, seen)
                                      for s in statements):
            return []
        return [(root, attributes)]

    def hooks(self, found, cls, seen):
        """Whether constructing or subclassing local class ``cls`` can run
        code of the bundle: through a construction hook, a decorator or a
        class keyword (a metaclass) of its own or of a base."""
        if id(cls) in seen:
            return True
        seen.add(id(cls))
        if cls.decorator_list or cls.keywords or any(_bound(s) & _HOOKS for s in cls.body):
            return True
        return any(self.callee(found, base, seen) for base in cls.bases)

    def use(self, module, name, attributes, where):
        """Track what a top-level ``name`` of ``module`` refers to."""
        found = self.modules[module]
        if name in found.binds:
            self.define(module, name)
            for target in _binding_imports(found, name):
                self.follow(target, attributes, f"{where} uses {name} as a value")
        elif name not in _IMPLICIT:
            self.unresolved(module, name, f"{where} uses {name}, which is not defined at its top level")

    def track(self, module, index):
        if index not in self.tracked[module]:
            self.tracked[module].add(index)
            self.pending.append((module, index))

    def define(self, module, name):
        """Track the statements binding ``name`` in ``module``."""
        if name in self.names[module] or module in self.whole:
            return
        self.names[module].add(name)
        found = self.modules[module]
        if name not in found.binds:
            self.unresolved(module, name, f"{name} is not defined at its top level")
            return
        for index in found.binds[name]:
            self.track(module, index)

    def widen(self, module, reason):
        """Track every statement of ``module``."""
        if module in self.whole:
            return
        self.whole[module] = reason
        self.execute(module)
        for index in range(len(self.modules[module].statements)):
            self.track(module, index)

    def unresolved(self, module, name, reason):
        found = self.modules[module]
        if found.stars:
            # The name may come from a star import: track what each brings.
            for index in found.stars:
                self.track(module, index)
                for target in _targets(found.statements[index], found.package):
                    self.follow(target, None, f"{found.label} imports * from {target[1]}")
        else:
            self.widen(module, reason)

    def execute(self, module):
        """Note that importing ``module`` runs it, and its parent packages."""
        parts = module.split(".")
        for end in range(1, len(parts) + 1):
            name = ".".join(parts[:end])
            if name in self.modules:
                self.executed.add(name)

    def analyze(self, module, index):
        found = self.modules[module]
        statement = found.statements[index]
        where = _where(found, statement)
        refs = _References(found.package)
        refs.visit(statement)
        if refs.dynamic_scope:
            self.widen(module, f"{where} {refs.dynamic_scope}")
        for computed in refs.refused:
            raise ValueError(
                f"{found.label}, line {computed.lineno}: {where} imports a module whose name is "
                "computed at run time, so its code cannot be captured; import the module with an "
                "import statement instead"
            )
        for literal in refs.literal_imports:
            self.follow(("module", literal), None, f"{where} imports {literal} by name")
        # A top-level import binds names for others to use; only its own
        # nested imports (inside a function) bind names for this statement.
        top_import = isinstance(statement, (ast.Import, ast.ImportFrom))
        for name, attributes in refs.uses:
            nested = refs.imports.get(name, []) if not top_import else []
            for target in nested:
                self.follow(target, attributes, f"{where} uses {name} as a value")
            if name in found.binds:
                self.define(module, name)
                for target in _binding_imports(found, name):
                    self.follow(target, attributes, f"{where} uses {name} as a value")
            elif not nested and name not in _IMPLICIT and name not in refs.local:
                self.unresolved(module, name, f"{where} uses {name}, which is not defined at its top level")

    def follow(self, target, attributes, reason):
        """Track what ``target``, an import, provides to a use of
        ``attributes`` on it (``None`` for a use of the value itself)."""
        kind, base = target[0], target[1]
        if base.partition(".")[0] == "acquirium":
            # Only the declaration surface is covered by source identity
            # alone. Passing the module around or invoking another API
            # also requires the release used at installation.
            use = [target[2], *(attributes or ())] if kind == "from" else attributes
            if base != "acquirium" or not use or len(use) != 1 or use[0] not in {
                "Transform", "CanonicalTransform", "Output", "FixedBucket", "Pointwise", "Rolling",
            }:
                self.distributions.add("acquirium")
            return
        if kind == "from":
            name = target[2]
            submodule = f"{base}.{name}"
            if self._local(submodule):
                target, kind, base = ("module", submodule), "module", submodule
            else:
                if self._local(base):
                    self.execute(base)
                    self.define(base, name)
                else:
                    self._external(base)
                return
        if kind == "star":
            if self._local(base):
                self.widen(base, reason)
            else:
                self._external(base)
            return
        if not self._local(base):
            self._external(base)
            return
        self.execute(base)
        # Walk the attributes through submodules to a definition.
        module = base
        for attribute in attributes or ():
            if self._local(f"{module}.{attribute}"):
                module = f"{module}.{attribute}"
                self.execute(module)
                continue
            self.define(module, attribute)
            return
        self.widen(module, reason)

    def _local(self, module):
        return module in self.modules and module != ""

    def _external(self, module):
        if _runtime(module):
            return
        distribution = _distribution(module.split(".")[0])
        if distribution is None:
            # Capture packs every local module the code imports, so this one
            # is neither in the bundle nor installed.
            raise ValueError(f"{self.modules[''].label} uses {module!r}, which is neither "
                             "captured with the transform nor installed")
        self.distributions.add(distribution)

    def ordered(self):
        """Whether statement order can change what this transform's
        tracked statements compute: when one of them has effects, runs
        load-time code that reaches the bundle, or binds a name another
        tracked statement binds too."""
        for name, indices in self.tracked.items():
            found = self.modules[name]
            for index in indices:
                if not _defines(found.statements[index]) or self.touched(name, index) != frozenset():
                    return True
            if any(len(found.binds[defined]) > 1 for defined in self.names[name] & found.binds.keys()):
                return True
        return False

    def manifest(self, sequential):
        identity, definitions = {}, {}
        ordered = self.ordered()
        if ordered:
            # Where each local module is first imported fixes when its
            # load-time code runs among the others'.
            for name in self.executed:
                found = self.modules[name]
                for index, statement in enumerate(found.statements):
                    if isinstance(statement, (ast.Import, ast.ImportFrom)) and any(
                            target in self.executed for target in _load_imports_of(statement, found.package)):
                        self.tracked[name].add(index)
        for name, module in self.modules.items():
            indices = sorted(self.tracked[name])
            if not indices:
                continue
            if name in self.whole:
                # Every statement, in the order the module runs them.
                identity[name] = [module.dumps[i] for i in indices]
                definitions[module.label] = {WHOLE: _digest(identity[name])}
                continue
            # Each definition by its own statements, kept in order among
            # those that bind one name; the others in order.
            named = {defined: [module.dumps[i] for i in module.binds[defined]]
                     for defined in sorted(self.names[name] & module.binds.keys())}
            covered = {i for defined in named for i in module.binds[defined]}
            other = [module.dumps[i] for i in indices if i not in covered]
            definitions[module.label] = {defined: _digest(dumps) for defined, dumps in named.items()}
            if other:
                definitions[module.label][TOP_LEVEL] = _digest(other)
            if ordered:
                identity[name] = [module.dumps[i] for i in indices]
                # Which statement comes where, so that a preview can tell a
                # reordering from an edit.
                definitions[module.label][ORDER] = _digest(
                    [sorted(_bound(module.statements[i])) for i in indices])
            else:
                identity[name] = {"definitions": named, "other": other}
        if self.whole:
            self.distributions.add("acquirium")
        distributions = sorted(self.distributions)
        return {
            "fingerprint": _digest({
                "entrypoint": self.entrypoint, "sequential": bool(sequential),
                "modules": identity, "distributions": distributions,
            }),
            "definitions": definitions,
            "distributions": distributions,
            "widened": [f"{self.modules[name].label}: {reason}" for name, reason in sorted(self.whole.items())],
        }


def _digest(value):
    return sha256(canonical_json(value).encode()).hexdigest()


def _main_guard(statement):
    """Whether ``statement`` is ``if __name__ == "__main__":`` with no
    ``else``: the only form whose code never runs on a worker, which never
    loads a module as ``__main__``. Any other test of ``__name__`` is an
    ordinary statement."""
    if not isinstance(statement, ast.If) or statement.orelse:
        return False
    test = statement.test
    if not (isinstance(test, ast.Compare) and len(test.ops) == 1 and isinstance(test.ops[0], ast.Eq)):
        return False
    sides = [test.left, test.comparators[0]]
    names = [side for side in sides if isinstance(side, ast.Name) and side.id == "__name__"]
    constants = [side for side in sides if isinstance(side, ast.Constant) and side.value == "__main__"]
    return len(names) == 1 and len(constants) == 1


def _defines(statement):
    """Whether ``statement`` only defines the names it binds."""
    if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef,
                              ast.Import, ast.ImportFrom, ast.Pass)):
        return True
    if isinstance(statement, ast.Assign):
        return all(_plain(target) for target in statement.targets)
    if isinstance(statement, (ast.AnnAssign, ast.AugAssign)):
        return isinstance(statement.target, ast.Name)
    if isinstance(statement, ast.Expr):
        # A docstring, or another bare constant.
        return isinstance(statement.value, ast.Constant)
    return type(statement).__name__ == "TypeAlias"


def _plain(target):
    if isinstance(target, ast.Name):
        return True
    if isinstance(target, ast.Starred):
        return _plain(target.value)
    return isinstance(target, (ast.Tuple, ast.List)) and all(_plain(t) for t in target.elts)


_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda,
           ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


def _module_level(statement):
    """The nodes of a top-level statement that run in the module's scope:
    not the bodies of the functions, classes and comprehensions it holds."""
    stack = [statement]
    while stack:
        node = stack.pop()
        yield node
        if node is not statement and isinstance(node, _SCOPES):
            continue
        if node is statement and isinstance(node, _SCOPES):
            # Decorators, defaults and bases run at module level; bodies do not.
            stack.extend(getattr(node, "decorator_list", []))
            stack.extend(getattr(node, "bases", []))
            continue
        stack.extend(ast.iter_child_nodes(node))


def _load_time(statement):
    """The nodes of a top-level statement that run as its module loads:
    everything but the bodies of the functions and lambdas it defines. Their
    decorators, defaults and annotations run, and so do class bodies and
    comprehensions."""
    stack = [statement]
    while stack:
        node = stack.pop()
        yield node
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            stack.extend(node.decorator_list)
            stack.append(node.args)
            if node.returns is not None:
                stack.append(node.returns)
        elif isinstance(node, ast.Lambda):
            stack.append(node.args)
        else:
            stack.extend(ast.iter_child_nodes(node))


def _uses(expression, package):
    """The global names ``expression`` reads, as ``(name, attributes)``."""
    refs = _References(package)
    refs.visit(expression)
    return [(name, attributes) for name, attributes in refs.uses if name not in refs.local]


def _read_names(tree):
    """Every name a module reads anywhere, and those it exports in ``__all__``."""
    read = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
    for node in ast.walk(tree):
        if (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets)
                and isinstance(node.value, (ast.List, ast.Tuple))):
            read |= {item.value for item in node.value.elts if isinstance(item, ast.Constant)}
    return read


def _imported(target, local):
    """The module an import target loads: a submodule named by ``from``
    when it is one of the bundle's (``local``), else the base."""
    if target[0] == "from" and local(f"{target[1]}.{target[2]}"):
        return f"{target[1]}.{target[2]}"
    return target[1]


def _runtime(module):
    """Whether ``module`` belongs to the runtime the wrapper pins whole."""
    top = (module or "").split(".")[0]
    return top in sys.stdlib_module_names or top in ("__future__", "acquirium")


def _bound(statement):
    """The names a top-level statement binds in its module."""
    names = set()
    for node in _module_level(statement):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Import):
            names.update(alias.asname or alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.update(alias.asname or alias.name for alias in node.names if alias.name != "*")
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            names.add(node.id)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            names.add(node.name)
        elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name:
            names.add(node.name)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            names.add(node.rest)
    return names


def _targets(node, package):
    """What an import statement imports, as ``("module", name)`` for each
    ``import name``, ``("from", base, name)`` and ``("star", base)``, keyed
    by the name each binds (``None`` for a star)."""
    if isinstance(node, ast.Import):
        for alias in node.names:
            # "import a.b" binds a; "import a.b as c" binds the submodule.
            yield ("module", alias.name if alias.asname else alias.name.split(".")[0])
        return
    base = _base(node, package)
    for alias in node.names:
        yield ("star", base) if alias.name == "*" else ("from", base, alias.name)


def _base(node, package):
    if not node.level:
        return node.module
    return util.resolve_name("." * node.level + (node.module or ""), package)


def _binding_imports(module, name):
    """The imports that bind ``name`` at the top level of ``module``."""
    for index in module.binds[name]:
        for node in _module_level(module.statements[index]):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias, target in zip(node.names, _targets(node, module.package)):
                    bound = alias.asname or (alias.name.split(".")[0] if isinstance(node, ast.Import)
                                             else alias.name)
                    if bound == name:
                        yield target


def _load_imports(module):
    """The modules a module imports as it loads: every import statement
    outside its functions and classes, including the submodules ``import
    a.b`` runs."""
    for statement in module.statements:
        yield from _load_imports_of(statement, module.package)


def _load_imports_of(statement, package):
    for node in _module_level(statement):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = _base(node, package)
            yield base
            yield from (f"{base}.{alias.name}" for alias in node.names if alias.name != "*")


def _where(module, statement):
    """A short name for a statement in messages."""
    name = getattr(statement, "name", None)
    return f"{module.label} {name}" if name else f"{module.label} line {statement.lineno}"


def _chain(node):
    """``a.b.c`` as ``["a", "b", "c"]``, or ``None`` if not rooted in a name."""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return parts[::-1]


class _References(ast.NodeVisitor):
    """The global names one statement reads, and what it binds itself.

    ``uses`` lists ``(name, attributes)``: ``attributes`` is the chain read
    from the name (``helpers.f`` gives ``["f"]``), or ``None`` when the name
    is used as a value. ``local`` holds every name bound anywhere inside the
    statement, and ``imports`` the imports among them. A name bound both
    locally and at the top level is resolved at the top level as well, which
    can only track more.
    """

    def __init__(self, package):
        self.package = package
        self.uses, self.local, self.imports = [], set(), {}
        self.literal_imports, self.refused = [], []
        self.dynamic_scope = None

    def visit_Name(self, node):
        if isinstance(node.ctx, ast.Load):
            self.uses.append((node.id, None))
        else:
            self.local.add(node.id)

    def visit_Attribute(self, node):
        chain = _chain(node)
        if chain is None:
            self.generic_visit(node)
            return
        # A module's namespace read as a mapping: any of its names.
        if "__dict__" in chain[1:] or chain[:2] == ["sys", "modules"]:
            self.dynamic_scope = f"reads {'.'.join(chain)}"
        self.uses.append((chain[0], chain[1:]))

    def visit_FunctionDef(self, node):
        self.local.add(node.name)
        self.generic_visit(node)

    visit_AsyncFunctionDef = visit_ClassDef = visit_FunctionDef

    def visit_arg(self, node):
        self.local.add(node.arg)
        self.generic_visit(node)

    def visit_ExceptHandler(self, node):
        if node.name:
            self.local.add(node.name)
        self.generic_visit(node)

    def visit_Import(self, node):
        for alias, target in zip(node.names, _targets(node, self.package)):
            bound = alias.asname or alias.name.split(".")[0]
            self.local.add(bound)
            self.imports.setdefault(bound, []).append(target)

    def visit_ImportFrom(self, node):
        for alias, target in zip(node.names, _targets(node, self.package)):
            if alias.name == "*":
                continue
            bound = alias.asname or alias.name
            self.local.add(bound)
            self.imports.setdefault(bound, []).append(target)

    def visit_Global(self, node):
        # A function that assigns a global changes what other code reads.
        self.uses.extend((name, None) for name in node.names)

    def visit_Call(self, node):
        chain = _chain(node.func) or []
        if chain in (["globals"], ["eval"], ["exec"], ["vars"], ["locals"]):
            self.dynamic_scope = f"calls {chain[0]}()"
        elif chain == ["__import__"] or chain[-1:] == ["import_module"]:
            first = node.args[0] if node.args else None
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                self.literal_imports.append(first.value)
            else:
                self.refused.append(node)
        self.generic_visit(node)

"""Identify the calculation inside a captured transform bundle.

Workers receive complete files. To avoid rebuilding unrelated transforms,
Beniget resolves each read to its Python bindings within a file. We follow
those bindings across captured imports, including re-exports, starting at
the transform class. A dynamic lookup can require the whole module.

Importing also runs code. Statements with side effects and definitions
whose initialization can mutate tracked objects join the calculation.
The manifest records normalized syntax, significant statement order and
external dependencies so preview and deployment make the same decision.
"""

from __future__ import annotations

import ast
import builtins
from functools import lru_cache
from hashlib import sha256
from importlib import util
from pathlib import Path
import sys

import beniget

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
_IMPORT = (ast.Import, ast.ImportFrom)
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
    modules = {"": _module(path.name, read(function), None)}
    for helper in function.get("helpers", ()):
        name, origin = helper["name"], Path(helper["path"])
        package = name if origin.name == "__init__.py" else name.rpartition(".")[0] or None
        label = name.replace(".", "/") + ("/__init__.py" if origin.name == "__init__.py" else ".py")
        modules[name] = _module(label, read(helper), package)
    tracker = _Tracker(modules, function["entrypoint"])
    tracker.run()
    return tracker.manifest(function.get("sequential", False))


class _Bindings(beniget.DefUseChains):
    def warn(self, msg, node):
        # The bundle can refer to names supplied by the worker. Unresolved
        # reads widen the fingerprint below, without printing to CLI stdout.
        pass


class _Module:
    """Analyze a captured file once, without importing or executing it."""

    def __init__(self, label, source, package):
        tree = ast.parse(source)
        tree.body = [s for s in tree.body if not _main_guard(s)]
        self.label = label
        self.statements = tree.body
        self.dumps = [ast.dump(s) for s in tree.body]
        chains = _Bindings()
        chains.visit(tree)
        # Cache only the resolved reads so the cyclic analysis graph can be freed.
        imports = {alias: target for node in ast.walk(tree) if isinstance(node, _IMPORT)
                   for alias, target in zip(node.names, _targets(node, package))}
        self.refs = _references(tree, chains, imports)
        self.hooks = {cls for cls in chains.locals if isinstance(cls, ast.ClassDef)
                      and any(d.name() in _HOOKS for d in chains.locals[cls])}
        self.loads = {}
        self.binds, self.targets = {}, {}
        self.bound, self.effects, self.stars, self.unread_imports = [], [], [], []
        read = _read_names(tree)
        # Include every binding of a global. Reading it during import can
        # see a different assignment from reading it later in calculate().
        bindings = {d.node: d.name() for d in chains.locals[tree]}
        for i, statement in enumerate(tree.body):
            names, loads = set(), set()
            for node in _load_time(statement):
                if node in bindings:
                    names.add(bindings[node])
                if isinstance(node, _IMPORT):
                    for alias in node.names:
                        target = imports[alias]
                        if alias in bindings:
                            self.targets.setdefault(bindings[alias], []).append(target)
                        loads.add(alias.name if isinstance(node, ast.Import) else target[1])
                        if target[0] == "from":
                            loads.add(f"{target[1]}.{target[2]}")
                        if target[0] == "star":
                            self.stars.append((i, target))
            if loads:
                self.loads[i] = loads
            self.bound.append(sorted(names))
            for key in names:
                self.binds.setdefault(key, []).append(i)
            if not _defines(statement):
                self.effects.append(i)
            if isinstance(statement, _IMPORT) and not names & read:
                self.unread_imports.extend((i, imports[a]) for a in statement.names if a.name != "*")

    def references(self, expression):
        """Yield resolved references in a statement or a load-time subexpression."""
        for node in ast.walk(expression):
            yield from self.refs.get(node, ())


def _references(tree, chains, imports):
    """Map reads to module bindings or imports local to a method.

    A parameter named like a global must not pull that global into the
    calculation. Keep the path after each name so reading helpers.f only
    follows f, even if helpers is itself an alias or a re-export.
    """
    globals_ = {d.node for d in chains.locals[tree]}
    parents = {node.value: node for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    uses = beniget.UseDefChains(chains).chains
    refs = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Global):
            refs[node] = [(name, (), None) for name in node.names]
        if not isinstance(node, ast.Name) or not isinstance(node.ctx, ast.Load):
            continue
        path = []
        child = node
        while child in parents:
            child = parents[child]
            path.append(child.attr)
        defs = uses.get(node, ())
        targets = [imports[d.node] for d in defs if d.node in imports and d.node not in globals_]
        # None sends this read through module lookup, including star imports.
        if not defs or any(d.node in globals_ for d in defs):
            targets.append(None)
        if targets:
            refs[node] = [(node.id, tuple(path), target) for target in targets]
    return refs


@lru_cache(maxsize=256)
def _module(label, source: bytes, package) -> _Module:
    """Parse a module once per distinct source: a reload fingerprints every
    transform of a file from the same bytes. Trackers only read it."""
    return _Module(label, source, package)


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
        self.followed = set()

    def run(self):
        if self.entrypoint is not None:
            entry = self.modules[""]
            if self.entrypoint not in entry.binds:
                raise ValueError(f"{entry.label} does not define {self.entrypoint!r} at its top level")
            self.use("", self.entrypoint, (), entry.label)
        # Loading a module can pull in more modules. A definition whose
        # initializer touches a tracked object can in turn add new reads.
        loaded = set()
        while True:
            while self.pending:
                self.analyze(*self.pending.pop())
            if not self.load:
                return
            for name in sorted(self.executed - loaded):
                loaded.add(name)
                found = self.modules[name]
                for index in found.effects:
                    self.track(name, index)
                # An unused import can still register a plugin when the module loads.
                for index, target in found.unread_imports:
                    if not self._local(target[1]) and not _runtime(target[1]):
                        self.track(name, index)
                        self._external(target[1])
                for imports in found.loads.values():
                    for target in sorted(imports):
                        self.execute(target)
            if self.pending or self.executed - loaded:
                continue
            # Even an unused assignment can mutate a shared list on import.
            # Check for overlap only after following all known imports and reads.
            reach = {(m, i) for m, indices in self.tracked.items() for i in indices}
            for name in sorted(loaded):
                for i in range(len(self.modules[name].statements)):
                    if i not in self.tracked[name]:
                        touched = self.touched(name, i)
                        if touched is None or touched & reach:
                            self.track(name, i)
            if not self.pending:
                return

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
                        if not isinstance(self.modules[name].statements[i], _IMPORT)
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
                    seeds += _uses(found, argument)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                # A decorator is called with what it decorates, and a class
                # statement runs its bases' subclass hooks and its metaclass.
                for decorator in node.decorator_list:
                    seeds += self.callee(found, decorator)
                if isinstance(node, ast.ClassDef):
                    for base in node.bases:
                        seeds += self.callee(found, base)
                    for keyword in node.keywords:
                        seeds += _uses(found, keyword.value)
            elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
                # The AST marks the target as a store, but += can modify
                # the previous value in place through an unrelated alias.
                seeds.append((node.target.id, None))
            elif isinstance(node, (ast.Attribute, ast.Subscript)) and isinstance(node.ctx, (ast.Store, ast.Del)):
                seeds += _uses(found, node.value)
        return seeds

    def callee(self, found, function, seen=None):
        """The uses through which calling ``function`` runs code of the
        bundle: none for a builtin, a library, or a local class whose
        construction runs library code only. ``seen`` holds the classes
        already being checked, against a class bound twice."""
        chain = _chain(function)
        if chain is None:
            return _uses(found, function)
        root, attributes = chain[0], chain[1:] or None
        if root not in found.binds:
            return [] if root in _IMPLICIT else [(root, attributes)]
        statements = [found.statements[i] for i in found.binds[root]]
        if all(isinstance(s, _IMPORT) for s in statements):
            if not any(self._local(t[1]) for t in found.targets.get(root, ())):
                return []
        seen = set() if seen is None else seen
        if attributes is None and all(isinstance(s, ast.ClassDef) and not self.hooks(found, s, seen)
                                      for s in statements):
            return []
        return [(root, attributes)]

    def hooks(self, found, cls, seen):
        """Whether constructing or subclassing local class ``cls`` can run
        code of the bundle: through a construction hook, a decorator or a
        class keyword (a metaclass) of its own or of a base."""
        if cls in seen or cls in found.hooks or cls.decorator_list or cls.keywords:
            return True
        seen.add(cls)
        return any(self.callee(found, base, seen) for base in cls.bases)

    def use(self, module, name, attributes, where):
        """Track what a top-level ``name`` of ``module`` refers to."""
        found = self.modules[module]
        if name in found.binds:
            self.names[module].add(name)
            for index in found.binds[name]:
                self.track(module, index)
            for target in found.targets.get(name, ()):
                self.follow(target, attributes, f"{where} uses {name} as a value")
        elif name not in _IMPLICIT:
            self.unresolved(module, name, f"{where} uses {name}, which is not defined at its top level")

    def track(self, module, index):
        if index not in self.tracked[module]:
            self.tracked[module].add(index)
            self.pending.append((module, index))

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
            for index, target in found.stars:
                self.track(module, index)
                self.follow(target, (), f"{found.label} imports * from {target[1]}")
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
        for name, attrs, target in found.references(statement):
            if target is not None:
                self.follow(target, attrs, f"{where} uses {name} as a value")
            else:
                self.use(module, name, attrs, where)
        for node in ast.walk(statement):
            if isinstance(node, ast.Attribute):
                chain = _chain(node)
                if chain and ("__dict__" in chain or chain[:2] == ["sys", "modules"]):
                    self.widen(module, f"{where} reads {'.'.join(chain)}")
            if not isinstance(node, ast.Call):
                continue
            chain = _chain(node.func) or []
            if chain in (["globals"], ["eval"], ["exec"], ["vars"], ["locals"]):
                self.widen(module, f"{where} calls {chain[0]}()")
            elif chain == ["__import__"] or chain[-1:] == ["import_module"]:
                first = node.args[0] if node.args else None
                if not isinstance(first, ast.Constant) or not isinstance(first.value, str):
                    raise ValueError(
                        f"{found.label}, line {node.lineno}: {where} imports a module whose name is "
                        "computed at run time, so its code cannot be captured; import the module with an "
                        "import statement instead"
                    )
                self.follow(("module", first.value), (), f"{where} imports {first.value} by name")

    def follow(self, target, attributes, reason):
        """Track what ``target``, an import, provides to a use of
        ``attributes`` on it (``None`` for a use of the value itself)."""
        # A re-export is another import. Follow each path once even if
        # modules import one another, preserving distinct attribute reads.
        key = target, tuple(attributes or ())
        if key in self.followed:
            return
        self.followed.add(key)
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
        if not self._local(base):
            self._external(base)
            return
        self.execute(base)
        if kind == "star":
            self.widen(base, reason)
            return
        # Both "from pkg import f" and "pkg.f" can select a submodule
        # or a name exported by the package.
        path = (*target[2:], *(attributes or ()))
        for i, name in enumerate(path):
            child = f"{base}.{name}"
            if not self._local(child):
                self.use(base, name, path[i + 1:], reason)
                return
            self.execute(child)
            base = child
        self.widen(base, reason)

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
        # One digest detects a change. Per-definition digests explain it in the preview.
        identity, definitions = {}, {}
        ordered = self.ordered()
        if ordered:
            # Where each local module is first imported fixes when its
            # load-time code runs among the others'.
            for name in self.executed:
                found = self.modules[name]
                for index, imports in found.loads.items():
                    if isinstance(found.statements[index], _IMPORT) and imports & self.executed:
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
                    [module.bound[i] for i in indices])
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


def _uses(module, expression):
    return [(name, attrs) for name, attrs, _ in module.references(expression)]


def _read_names(tree):
    """Every name a module reads anywhere, and those it exports in ``__all__``."""
    read = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
    for node in ast.walk(tree):
        if (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets)
                and isinstance(node.value, (ast.List, ast.Tuple))):
            read |= {item.value for item in node.value.elts if isinstance(item, ast.Constant)}
    return read


def _runtime(module):
    """Whether ``module`` belongs to the runtime the wrapper pins whole."""
    top = (module or "").split(".")[0]
    return top in sys.stdlib_module_names or top in ("__future__", "acquirium")


def _targets(node, package):
    """Yield one resolved import target per alias, in source order."""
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

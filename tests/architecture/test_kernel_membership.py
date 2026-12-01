"""KernelMembership: direction, purity, single-consumer eviction (DOCTRINE §2)."""

from __future__ import annotations

from cara.architecture.scanners import KernelMembership

from ._fixtures import make_manifest, write


def test_models_importing_gates_is_a_direction_violation(tmp_path):
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "models" / "User.py",
        "from commons.gates import PERMISSIONS\n\n\nclass User:\n    pass\n",
    )
    findings = KernelMembership.scan(manifest)
    assert any("kernel direction violation" in f.message for f in findings)


def test_models_importing_nothing_else_passes(tmp_path):
    manifest = make_manifest(tmp_path)
    write(tmp_path / "commons" / "models" / "User.py", "class User:\n    pass\n")
    assert KernelMembership.scan(manifest) == []


def test_contracts_may_import_models_but_not_gates(tmp_path):
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "contracts" / "Envelope.py",
        "from commons.models import User\n\n\nclass Envelope:\n    pass\n",
    )
    assert KernelMembership.scan(manifest) == []

    write(
        tmp_path / "commons" / "contracts" / "Leaky.py",
        "from commons.gates import PERMISSIONS\n",
    )
    findings = KernelMembership.scan(manifest)
    assert any("kernel direction violation" in f.message for f in findings)


def test_direction_allowlist_suppresses_a_pinned_leak(tmp_path):
    manifest = make_manifest(
        tmp_path,
        seam_allowlists={"kernel_direction": {"commons/models/User.py": 1}},
    )
    write(
        tmp_path / "commons" / "models" / "User.py",
        "from commons.gates import PERMISSIONS\n\n\nclass User:\n    pass\n",
    )
    assert KernelMembership.scan(manifest) == []


def test_direction_allowlist_flags_a_stale_pin(tmp_path):
    manifest = make_manifest(
        tmp_path,
        seam_allowlists={"kernel_direction": {"commons/models/User.py": 1}},
    )
    write(tmp_path / "commons" / "models" / "User.py", "class User:\n    pass\n")
    findings = KernelMembership.scan(manifest)
    assert any("stale allowlist pin" in f.message for f in findings)


def test_pure_module_importing_a_side_effect_facade_is_a_finding(tmp_path):
    manifest = make_manifest(
        tmp_path,
        pure_modules=frozenset({"ProfitMath"}),
        side_effect_facade_roots=frozenset({"cara.facades"}),
    )
    write(
        tmp_path / "commons" / "shared" / "ProfitMath.py",
        "from cara.facades import DB\n\n\ndef margin():\n    return DB\n",
    )
    findings = KernelMembership.scan(manifest)
    assert any("side-effect facade" in f.message for f in findings)


def test_pure_module_without_facade_import_passes(tmp_path):
    manifest = make_manifest(
        tmp_path,
        pure_modules=frozenset({"ProfitMath"}),
        side_effect_facade_roots=frozenset({"cara.facades"}),
    )
    write(
        tmp_path / "commons" / "shared" / "ProfitMath.py", "def margin():\n    return 1\n"
    )
    assert KernelMembership.scan(manifest) == []


def test_pure_module_may_import_non_stateful_name_from_facade_module(tmp_path):
    manifest = make_manifest(
        tmp_path,
        pure_modules=frozenset({"ProfitMath"}),
        side_effect_facade_roots=frozenset({"cara.facades"}),
        side_effect_facade_names=frozenset({"DB", "Cache", "Bus"}),
    )
    write(
        tmp_path / "commons" / "shared" / "ProfitMath.py",
        "from cara.facades import Config\n\n\ndef margin():\n    return Config\n",
    )
    assert KernelMembership.scan(manifest) == []


def test_query_only_gate_persistence_module_is_a_finding(tmp_path):
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "gates" / "persistence" / "ReportRepository.py",
        "class ReportRepository:\n"
        "    def rows(self):\n"
        "        return Report.where('status', 'open').get()\n",
    )

    findings = KernelMembership.scan(manifest)

    assert any("query-only gate persistence module" in f.message for f in findings)


def test_gate_persistence_orm_write_and_sql_cas_pass(tmp_path):
    manifest = make_manifest(tmp_path)
    persistence = tmp_path / "commons" / "gates" / "persistence"
    write(
        persistence / "WriterRepository.py",
        "class WriterRepository:\n"
        "    def create(self, values):\n"
        "        return Product.create(values)\n",
    )
    write(
        persistence / "ClaimRepository.py",
        "class ClaimRepository:\n"
        "    def claim(self, row_id):\n"
        "        return DB.select_one(\"UPDATE jobs SET status = 'claimed' \"\n"
        '            "WHERE id = %s RETURNING id", [row_id])\n',
    )

    assert KernelMembership.scan(manifest) == []


def test_gate_persistence_lock_ladder_is_an_atomic_invariant(tmp_path):
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "gates" / "persistence" / "LockRepository.py",
        "class LockRepository:\n"
        "    def lock(self, row_id):\n"
        "        return Item.where('id', row_id).lock_for_update().first()\n",
    )

    assert KernelMembership.scan(manifest) == []


def test_gate_persistence_locked_sql_read_is_an_atomic_invariant(tmp_path):
    """``SELECT … FOR NO KEY UPDATE`` is the SQL spelling of the lock ladder."""
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "gates" / "persistence" / "DueRepository.py",
        "class DueRepository:\n"
        "    def lock_due(self, row_id):\n"
        '        return DB.select_one("SELECT * FROM tenant WHERE id = %s "\n'
        '            "FOR NO KEY UPDATE", [row_id])\n',
    )

    assert KernelMembership.scan(manifest) == []


def test_gate_persistence_advisory_lock_is_an_atomic_invariant(tmp_path):
    """``pg_advisory_xact_lock`` (and ``DB.advisory_xact_lock``) hold a key
    for the caller's writes: the key form of the lock ladder."""
    manifest = make_manifest(tmp_path)
    persistence = tmp_path / "commons" / "gates" / "persistence"
    write(
        persistence / "FoldLockRepository.py",
        "class FoldLockRepository:\n"
        "    def hold(self, tenant_id):\n"
        '        DB.select_one("SELECT pg_advisory_xact_lock_shared("\n'
        "            f\"hashtext('fold:{tenant_id}')) IS NULL AS held\")\n",
    )
    write(
        persistence / "KeyLockRepository.py",
        "class KeyLockRepository:\n"
        "    def hold(self, key):\n"
        "        DB.advisory_xact_lock(key)\n",
    )

    assert KernelMembership.scan(manifest) == []


def test_gate_persistence_advisory_lock_read_is_still_query_only(tmp_path):
    """Reading ``pg_locks`` takes no lock: the module stays query-only."""
    manifest = make_manifest(tmp_path)
    write(
        tmp_path / "commons" / "gates" / "persistence" / "LockReportRepository.py",
        "class LockReportRepository:\n"
        "    def held(self):\n"
        "        return DB.select(\"SELECT * FROM pg_locks WHERE locktype = 'advisory'\")\n",
    )

    findings = KernelMembership.scan(manifest)

    assert any("query-only gate persistence module" in f.message for f in findings)


def test_single_consumer_shared_module_is_a_finding(tmp_path):
    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared import Fx\n")
    write(consumer_b / "services" / "Other.py", "X = 1\n")
    from dataclasses import replace

    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")
    findings = KernelMembership.scan(manifest)
    assert any("'Fx' is consumed by 1 process tree(s)" in f.message for f in findings)


def test_zero_consumer_shared_module_is_a_finding(tmp_path):
    """A module that falls to ZERO consumers fails §2 harder than one that
    falls to one, and the ``== 1`` predicate this replaced passed it in
    silence — cheapa's ``shared/catalog/Brands.py`` was a dead re-export
    projection no tree imported and the scanner never said a word."""
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Other.py", "X = 1\n")
    write(consumer_b / "services" / "Other.py", "X = 1\n")
    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")

    findings = KernelMembership.scan(manifest)

    assert any("'Fx' is consumed by 0 process tree(s)" in f.message for f in findings)


def test_single_consumer_allowlist_suppresses_the_finding(tmp_path):
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared import Fx\n")
    write(consumer_b / "services" / "Other.py", "X = 1\n")
    manifest = make_manifest(tmp_path, single_consumer_allowlist=frozenset({"Fx"}))
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")
    assert KernelMembership.scan(manifest) == []


def test_single_consumer_allowlist_rejects_a_stale_pin(tmp_path):
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared import Fx\n")
    write(consumer_b / "services" / "Uses.py", "from app.shared import Fx\n")
    manifest = make_manifest(tmp_path, single_consumer_allowlist=frozenset({"Fx"}))
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")

    findings = KernelMembership.scan(manifest)

    assert any("stale single_consumer_allowlist pin" in f.message for f in findings)


def test_transitive_shared_imports_prove_consumers(tmp_path):
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared import Reader\n")
    write(consumer_b / "services" / "Uses.py", "from app.shared import Writer\n")
    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    shared = tmp_path / "commons" / "shared"
    write(shared / "Reader.py", "from commons.shared.Core import VALUE\n")
    write(shared / "Writer.py", "from .Core import VALUE\n")
    write(shared / "Core.py", "VALUE = 1\n")

    findings = KernelMembership.scan(manifest)

    assert not any("'Core' is consumed by" in f.message for f in findings)


def test_kernel_internal_consumer_makes_shared_module_cross_process(tmp_path):
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared import Fx\n")
    write(consumer_b / "services" / "Other.py", "X = 1\n")
    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")
    write(
        tmp_path / "commons" / "gates" / "UsesFx.py",
        "from commons.shared import Fx\n",
    )
    assert KernelMembership.scan(manifest) == []


def test_single_consumer_check_noops_with_fewer_than_two_consumer_roots(tmp_path):
    manifest = make_manifest(tmp_path)
    write(tmp_path / "commons" / "shared" / "Fx.py", "def convert():\n    return 1\n")
    assert KernelMembership.scan(manifest) == []


def test_lazy_generated_theme_barrel_proves_both_consumers(tmp_path):
    """A ``_LAZY_EXPORTS`` barrel re-exports names just like an eager one.

    ``BarrelGenerator`` emits generated barrels as a ``_LAZY_EXPORTS`` dict
    literal, so a consumer writes ``from app.shared.catalog import convert``
    and never names the defining module. Reading only eager
    ``from .Fx import convert`` statements makes that consumer invisible and
    reports a genuinely two-process module as single-consumer eviction debt.
    """
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared.catalog import convert\n")
    write(consumer_b / "services" / "Uses.py", "from app.shared.catalog import convert\n")

    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    shared = tmp_path / "commons" / "shared"
    write(shared / "catalog" / "Fx.py", "def convert():\n    return 1\n")
    write(
        shared / "catalog" / "__init__.py",
        "_LAZY_EXPORTS: dict[str, tuple[str, str]] = {\n"
        '    "convert": (".Fx", "convert"),\n'
        "}\n"
        '__all__ = ["convert"]\n',
    )

    assert not [f for f in KernelMembership.scan(manifest) if "Fx" in f.message]


def test_lazy_generated_theme_barrel_still_reports_one_consumer(tmp_path):
    """The lazy form must not become a blanket amnesty: one consumer still fails."""
    from dataclasses import replace

    consumer_a = tmp_path / "deployable_a" / "app"
    consumer_b = tmp_path / "deployable_b" / "app"
    write(consumer_a / "services" / "Uses.py", "from app.shared.catalog import convert\n")
    write(consumer_b / "services" / "Other.py", "X = 1\n")

    manifest = make_manifest(tmp_path)
    manifest = replace(
        manifest,
        roots=replace(
            manifest.roots,
            consumer_roots={"a": (consumer_a,), "b": (consumer_b,)},
        ),
    )
    shared = tmp_path / "commons" / "shared"
    write(shared / "catalog" / "Fx.py", "def convert():\n    return 1\n")
    write(
        shared / "catalog" / "__init__.py",
        "_LAZY_EXPORTS: dict[str, tuple[str, str]] = {\n"
        '    "convert": (".Fx", "convert"),\n'
        "}\n"
        '__all__ = ["convert"]\n',
    )

    findings = KernelMembership.scan(manifest)
    assert any("'Fx' is consumed by 1 process tree(s)" in f.message for f in findings)

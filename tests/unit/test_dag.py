import pytest
from registry.dag import DAG, CyclicDependencyError


def test_resolve_no_deps():
    dag = DAG()
    dag.update("ma_20", [])
    result = dag.resolve(["ma_20"])
    assert result == ["ma_20"]


def test_resolve_with_deps():
    dag = DAG()
    dag.update("raw_close", [])
    dag.update("ma_20", ["raw_close"])
    dag.update("momentum", ["ma_20"])
    result = dag.resolve(["momentum"])
    assert result.index("raw_close") < result.index("ma_20")
    assert result.index("ma_20") < result.index("momentum")
    assert set(result) == {"raw_close", "ma_20", "momentum"}


def test_resolve_multiple_requested():
    dag = DAG()
    dag.update("a", [])
    dag.update("b", ["a"])
    dag.update("c", ["a"])
    result = dag.resolve(["b", "c"])
    assert "a" in result
    assert result.index("a") < result.index("b")
    assert result.index("a") < result.index("c")


def test_resolve_deduplicates_shared_deps():
    dag = DAG()
    dag.update("base", [])
    dag.update("x", ["base"])
    dag.update("y", ["base"])
    result = dag.resolve(["x", "y"])
    assert result.count("base") == 1


def test_cyclic_dependency_raises():
    dag = DAG()
    dag.update("a", ["b"])
    dag.update("b", ["a"])
    with pytest.raises(CyclicDependencyError):
        dag.resolve(["a"])


def test_remove_factor():
    dag = DAG()
    dag.update("a", [])
    dag.update("b", ["a"])
    dag.remove("b")
    result = dag.resolve(["a"])
    assert result == ["a"]


def test_resolve_unknown_factor_raises():
    dag = DAG()
    with pytest.raises(KeyError):
        dag.resolve(["nonexistent"])

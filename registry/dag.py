from collections import defaultdict, deque


class CyclicDependencyError(Exception):
    pass


class DAG:
    def __init__(self):
        self._deps: dict[str, list[str]] = {}  # name -> direct depends_on

    def update(self, name: str, depends_on: list[str]):
        self._deps[name] = depends_on

    def remove(self, name: str):
        self._deps.pop(name, None)

    def resolve(self, requested: list[str]) -> list[str]:
        """Return topologically sorted list of all factors (transitive) needed for `requested`."""
        for name in requested:
            if name not in self._deps:
                raise KeyError(f"Factor '{name}' not registered in DAG")

        # Expand transitive dependencies
        needed: set[str] = set()
        stack = list(requested)
        while stack:
            node = stack.pop()
            if node in needed:
                continue
            if node not in self._deps:
                raise KeyError(f"Factor '{node}' not registered in DAG")
            needed.add(node)
            stack.extend(self._deps[node])

        # Kahn's algorithm for topological sort over the subgraph
        subgraph: dict[str, list[str]] = {
            n: [d for d in self._deps[n] if d in needed] for n in needed
        }
        in_degree: dict[str, int] = defaultdict(int)
        for node in needed:
            for dep in subgraph[node]:
                in_degree[node] += 1

        queue = deque(sorted(n for n in needed if in_degree[n] == 0))
        result: list[str] = []

        while queue:
            node = queue.popleft()
            result.append(node)
            for candidate in needed:
                if node in subgraph[candidate]:
                    in_degree[candidate] -= 1
                    if in_degree[candidate] == 0:
                        queue.append(candidate)

        if len(result) != len(needed):
            cycle_nodes = needed - set(result)
            raise CyclicDependencyError(
                f"Cyclic dependency detected among: {cycle_nodes}"
            )

        return result
